// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   flushDirectory,
   flushTree,
   syncDirectory,
   writeFileDurably,
} from "../core/durable_file";
import type { PackageFetched } from "../package_sources";
import * as crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import { PACKAGE_MANIFEST_NAME } from "../../constants";
import { PackageVersionError } from "../../errors";
import { logger } from "../../logger";
import {
   assertSafeEnvironmentPath,
   assertSafePackageName,
   safeJoinUnderRoot,
} from "../../path_safety";
import {
   noteLoadFailure,
   throwIfLoadAborted,
} from "../sessions/package_load_deadline";
import {
   hashPackageTreeWithFiles,
   SKIPPED_DIRECTORIES,
   type VersionFiles,
} from "./package_content_hash";
import { normalizePackageTree } from "./normalize_package_tree";
import {
   decodeVersionFiles,
   versionFilesDiffer,
   withDropped,
} from "./version_file_hashes";
import { isSemver, versionDirName } from "../../semver";
import {
   type PackageManifestRead,
   readPackageManifest,
} from "../core/package_manifest";
import { packageKeyOf } from "../core/registry_keys";

/** Downloads in progress, shared with the unversioned install path. */
const STAGING_DIR_NAME = ".staging";
/**
 * Unversioned trees moved aside by a package's first versioned publish. A tree
 * stays here only while that publish runs: it is dropped when the publish
 * commits and put back when it fails, and one left by a crash is put back at
 * startup unless the package has versions by then.
 */
const LEGACY_DIR_NAME = ".legacy";
/**
 * Under `.staging/`: one file per version folder a publish has placed and
 * not yet settled, at `.placing/<pkg>/<dir>`. A crash in that window leaves
 * a version folder no row may name; its marker says how far the publish got
 * (#2345). It holds {@link PLACING} from the placement, and
 * {@link COMMITTING} from just before the row's transaction: a `placing`
 * marker proves the row never committed, and a `committing` one proves
 * nothing on its own (see {@link PendingPhase}).
 */
export const PENDING_PLACEMENTS_DIR = path.join(STAGING_DIR_NAME, ".placing");
const PLACING = "placing";
const COMMITTING = "committing";
/**
 * How far a pending placement got. `placing`: its row's transaction never
 * began, so the folder is provably uncommitted. `committing`: it may have
 * committed, which only rows read after a replayed write-ahead log settle.
 * A marker that reads as anything else (a torn write) is `committing`.
 */
type PendingPhase = typeof PLACING | typeof COMMITTING;

/**
 * Each pending placement under `environmentPath`, by package then version
 * folder, with its {@link PendingPhase}.
 */
export async function readPendingPlacements(
   environmentPath: string,
): Promise<Map<string, Map<string, PendingPhase>>> {
   const root = path.join(environmentPath, PENDING_PLACEMENTS_DIR);
   const pending = new Map<string, Map<string, PendingPhase>>();
   const packages = await fs.promises
      .readdir(root, { withFileTypes: true })
      .catch(() => [] as fs.Dirent[]);
   for (const entry of packages) {
      if (!entry.isDirectory()) continue;
      const phases = new Map<string, PendingPhase>();
      const markers = await fs.promises
         .readdir(path.join(root, entry.name))
         .catch(() => [] as string[]);
      for (const dirName of markers) {
         // A write in flight (writeFileDurably's temporary file).
         if (dirName.startsWith(".")) continue;
         const content = await fs.promises
            .readFile(path.join(root, entry.name, dirName), "utf8")
            .catch(() => "");
         phases.set(dirName, content === PLACING ? PLACING : COMMITTING);
      }
      pending.set(entry.name, phases);
   }
   return pending;
}

/**
 * A version folder name: `versionDirName` of a semantic version, so the
 * version's own characters with `+` written as `_`. Checked on every name the
 * store joins into a path, including names read back from the registry.
 * Unambiguous by construction (the suffix must start with `-` or `_`), so a
 * long non-matching name fails in linear time.
 */
const DIR_NAME_RE = /^[0-9]+\.[0-9]+\.[0-9]+(?:[-_][0-9A-Za-z._-]*)?$/;

/** A downloaded tree, read and hashed, not yet placed. */
export interface StagedVersion {
   packageName: string;
   stagingPath: string;
   versionId: string;
   dirName: string;
   contentHash: string;
   /**
    * Its file manifest, read in the same pass as `contentHash`: what a
    * stored source that reads one of its files folds. Not kept yet.
    */
   files?: VersionFiles;
   /** The `description` of the version's own publisher.json. */
   description: string | null;
   /** The ref a GitHub clone came from (PackageFetched.gitRef). */
   gitRef?: string;
}

/** An unversioned tree held in `.legacy/` while a first versioned publish runs. */
interface LegacyTree {
   packageName: string;
   heldPath: string;
}

/**
 * A staged tree as a version places it: its content hash as fetched (a
 * version republished from the same source keeps it, whatever normalizing
 * changes), then the tree made plain (every link copied or removed), and the
 * file manifest of the plain tree, read again only when normalizing changed
 * it. What a publish keeps and a dry run of it loads with alike.
 */
export async function placeableTree(
   stagingPath: string,
): Promise<{ contentHash: string; files: VersionFiles }> {
   const walked = await hashPackageTreeWithFiles(stagingPath);
   const dropped = await normalizePackageTree(stagingPath);
   const files = withDropped(
      walked.files.refused.size > 0 || dropped.length > 0
         ? (await hashPackageTreeWithFiles(stagingPath)).files
         : walked.files,
      dropped,
   );
   return { contentHash: walked.contentHash, files };
}

/**
 * The files of a package's versions, under the environment directory:
 *
 *  - `<pkg>/<dir>/` holds one version, written once and never changed. `<dir>`
 *    is the version's `dir_name`; the registry row says which folders exist.
 *  - `.staging/<pkg>-<uuid>/` holds a download until it is placed.
 *  - `.legacy/<pkg>-<uuid>/` holds an unversioned tree a first versioned
 *    publish moved aside.
 *
 * It knows nothing of the registry or of loading: callers decide, from the
 * rows, what to place, restore and clean up, and hold the locks.
 */
export class VersionStore {
   private readonly environmentPath: string;

   constructor(environmentPath: string) {
      assertSafeEnvironmentPath(environmentPath);
      this.environmentPath = environmentPath;
   }

   /** Where a version's files live. */
   versionPath(packageName: string, dirName: string): string {
      assertSafePackageName(packageName);
      assertSafeDirName(dirName);
      return safeJoinUnderRoot(this.environmentPath, packageName, dirName);
   }

   /**
    * Download into a fresh staging folder, then read the version from the
    * tree's publisher.json and hash it. Takes no lock: this is the long part
    * of a publish. Refuses a missing or non-semver version with 400, and
    * removes the staging folder on any failure.
    */
   async stage(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
   ): Promise<StagedVersion> {
      assertSafePackageName(packageName);
      const stagingPath = safeJoinUnderRoot(
         this.environmentPath,
         STAGING_DIR_NAME,
         `${packageName}-${crypto.randomUUID()}`,
      );
      await fs.promises.mkdir(path.dirname(stagingPath), { recursive: true });
      try {
         const fetched = await downloader(stagingPath);
         const manifest = await readManifestVersion(stagingPath);
         const { contentHash, files } = await placeableTree(stagingPath);
         return {
            packageName,
            stagingPath,
            versionId: manifest.versionId,
            dirName: versionDirName(manifest.versionId),
            contentHash,
            files,
            description: manifest.description,
            ...(fetched?.gitRef !== undefined
               ? { gitRef: fetched.gitRef }
               : {}),
         };
      } catch (err) {
         // Before the cleanup's awaits: a cancel during them must not
         // replace this failure (a failed clone, say) with the cancel.
         noteLoadFailure(err);
         await removeQuietly(stagingPath);
         throw err;
      }
   }

   /** Remove a staged tree that will not be placed. */
   async discard(staged: { stagingPath: string }): Promise<void> {
      await removeQuietly(this.within(STAGING_DIR_NAME, staged.stagingPath));
   }

   /**
    * `candidate`, checked to sit inside this environment's `area` folder. The
    * staged and held paths callers hand back were made here, but the store
    * never removes or renames a path on the caller's word alone.
    */
   private within(area: string, candidate: string): string {
      const root = safeJoinUnderRoot(this.environmentPath, area);
      // Resolved first, so no `..` segment survives to escape; a package name
      // may still contain `..` inside a segment (`a..b`), which is harmless.
      const resolved = path.resolve(candidate);
      if (!resolved.startsWith(root + path.sep)) {
         throw new Error(
            `Not a path under ${area}: ${JSON.stringify(candidate)}`,
         );
      }
      return resolved;
   }

   /**
    * Move a staged tree into `<pkg>/<dir>/`. Write-once: a folder already
    * there is never replaced, and the staged tree is discarded instead.
    * Returns whether this call placed it. `pending`, for a placement whose
    * row is not yet committed: its marker is written first, as `placing`,
    * and stays until {@link settle} or {@link remove}.
    *
    * The tree is flushed to disk before the rename: a power loss never
    * leaves a version whose files are cut short, which nothing would notice.
    * A flush that fails places nothing and discards the staged tree. The
    * rename itself is flushed by {@link markCommitting}, or here for a
    * version whose row is already in.
    */
   async place(
      staged: StagedVersion,
      options: { pending?: boolean } = {},
   ): Promise<boolean> {
      const target = this.versionPath(staged.packageName, staged.dirName);
      if (await exists(target)) {
         await this.discard(staged);
         return false;
      }
      try {
         await flushTree(this.within(STAGING_DIR_NAME, staged.stagingPath), {
            skip: SKIPPED_DIRECTORIES,
            check: throwIfLoadAborted,
         });
      } catch (err) {
         // Before the cleanup's awaits, as in stage.
         noteLoadFailure(err);
         await this.discard(staged);
         throw err;
      }
      if (options.pending) {
         await this.markPlacing(staged.packageName, staged.dirName);
      }
      await fs.promises.mkdir(path.dirname(target), { recursive: true });
      await fs.promises.rename(
         this.within(STAGING_DIR_NAME, staged.stagingPath),
         target,
      );
      if (!options.pending) {
         // Best-effort: a version whose folder a power loss took reads as
         // missing, never as cut short, and is fetched or published again.
         for (const dir of this.foldersNaming(staged.packageName)) {
            await syncDirectory(dir);
         }
      }
      return true;
   }

   /** Write a version folder's `placing` marker: no row names the folder. */
   private async markPlacing(
      packageName: string,
      dirName: string,
   ): Promise<void> {
      const marker = this.pendingMarker(packageName, dirName);
      // A settle of another version can remove the emptied folder between
      // the two calls; then the folder is made again.
      for (let attempt = 1; ; attempt++) {
         await fs.promises.mkdir(path.dirname(marker), { recursive: true });
         try {
            // Whole on disk before the folder it is for: one a power loss
            // emptied would read as `committing`, and refuse the boot.
            await writeFileDurably(marker, PLACING);
            return;
         } catch (err) {
            if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
            if (attempt >= 3) throw err;
         }
      }
   }

   /**
    * Mark each version folder of a package whose rows are about to go while
    * its files stay, so the next boot does not take them for rows the store
    * lost (#2345); its {@link cleanup} then removes them.
    */
   async markLeftBehind(packageName: string): Promise<void> {
      assertSafePackageName(packageName);
      const entries = await fs.promises
         .readdir(safeJoinUnderRoot(this.environmentPath, packageName))
         .catch(() => [] as string[]);
      for (const dirName of entries) {
         if (!DIR_NAME_RE.test(dirName)) continue;
         await this.markPlacing(packageName, dirName);
      }
   }

   /** The folders whose entries lead to a package's version folders, inner first. */
   private foldersNaming(packageName: string): string[] {
      return [
         safeJoinUnderRoot(this.environmentPath, packageName),
         this.environmentPath,
         path.dirname(this.environmentPath),
      ];
   }

   /**
    * A pending placement's row is about to be written: from here its marker
    * no longer proves the row never committed (#2345). Called just before
    * the transaction. The version's folder is on disk by its name when this
    * returns, and a flush of it that fails throws, so the publish does not
    * commit; the caller then removes the folder and its marker.
    */
   async markCommitting(packageName: string, dirName: string): Promise<void> {
      const marker = this.pendingMarker(packageName, dirName);
      // On disk, with the folders that hold it, before the transaction: a
      // boot that finds its row and a `placing` marker, or none, would read
      // a committed version as one that never committed. A failure counts
      // here too: the system may report a disk error once, to the first
      // flush of a folder, and then answer the later one below with success.
      for (const dir of [
         this.environmentPath,
         path.join(this.environmentPath, STAGING_DIR_NAME),
         path.join(this.environmentPath, PENDING_PLACEMENTS_DIR),
      ]) {
         await flushDirectory(dir);
      }
      await writeFileDurably(marker, COMMITTING);
      // After the marker: a power loss before the commit then leaves no
      // version folder without the marker that says whose it is.
      for (const dir of this.foldersNaming(packageName)) {
         await flushDirectory(dir);
      }
   }

   /** Whether a version's folder is on disk. */
   async isPlaced(packageName: string, dirName: string): Promise<boolean> {
      return exists(this.versionPath(packageName, dirName));
   }

   /**
    * A pending placement's row committed: its marker goes, and the folders
    * that held it once they are empty, so a settled publish leaves nothing.
    */
   async settle(packageName: string, dirName: string): Promise<void> {
      const marker = this.pendingMarker(packageName, dirName);
      await removeQuietly(marker);
      // rmdir refuses a folder that is not empty: another placement's marker.
      for (const dir of [
         path.dirname(marker),
         path.dirname(path.dirname(marker)),
      ]) {
         await fs.promises.rmdir(dir).catch(() => {});
      }
   }

   /**
    * Remove one version's folder. Only for a version with no registry row: a
    * placement whose publish failed, or an orphan. A pending marker goes only
    * once the folder is known to be gone, so a folder a failed remove leaves,
    * or one that cannot be read, keeps it.
    */
   async remove(packageName: string, dirName: string): Promise<void> {
      await removeQuietly(this.versionPath(packageName, dirName));
      if (await isAbsent(this.versionPath(packageName, dirName))) {
         await this.settle(packageName, dirName);
      }
   }

   private pendingMarker(packageName: string, dirName: string): string {
      assertSafePackageName(packageName);
      assertSafeDirName(dirName);
      return safeJoinUnderRoot(
         this.environmentPath,
         PENDING_PLACEMENTS_DIR,
         packageName,
         dirName,
      );
   }

   /** Whether anything is at a package's folder. */
   async hasPackageFolder(packageName: string): Promise<boolean> {
      assertSafePackageName(packageName);
      return exists(safeJoinUnderRoot(this.environmentPath, packageName));
   }

   /**
    * Remove a package's folder only if it is an empty directory. rmdir refuses
    * one with files, but on Windows it would remove a junction (an older
    * release's link), so what is there is read first.
    */
   async removeEmptyPackageFolder(packageName: string): Promise<void> {
      assertSafePackageName(packageName);
      const target = safeJoinUnderRoot(this.environmentPath, packageName);
      const stat = await fs.promises.lstat(target).catch(() => undefined);
      if (!stat?.isDirectory()) return;
      await fs.promises.rmdir(target).catch(() => {});
   }

   /**
    * Remove every version folder of a package, with the package folder. It is
    * renamed into `.staging/` first, which startup sweeps, so a remove
    * stopped partway never leaves an empty package folder (#3092). One that
    * cannot be renamed is removed where it is.
    */
   async removePackage(packageName: string): Promise<void> {
      assertSafePackageName(packageName);
      const packagePath = safeJoinUnderRoot(this.environmentPath, packageName);
      if (await isAbsent(packagePath)) return;
      const aside = safeJoinUnderRoot(
         this.environmentPath,
         STAGING_DIR_NAME,
         `${packageName}-${crypto.randomUUID()}`,
      );
      try {
         await fs.promises.mkdir(path.dirname(aside), { recursive: true });
         await fs.promises.rename(packagePath, aside);
      } catch (err) {
         logger.warn("Could not set a package's folder aside to remove it", {
            packageName,
            error: err,
         });
         await removeQuietly(packagePath);
         return;
      }
      await removeQuietly(aside);
   }

   /**
    * Put a registered version's missing folder back, from `downloader` (its
    * `source_location`): {@link fetchForRestore}, then {@link place}. A
    * folder already present is left alone. Returns `placed` when the folder
    * is in place afterwards, `mismatch` when the location was fetched but
    * holds other content (fetching it again would only repeat that), and
    * `failed` when the fetch itself failed.
    */
   async restore(
      packageName: string,
      expected: {
         versionId: string;
         dirName: string;
         contentHash: string;
         /** The manifest it was published with, when one was kept. */
         fileManifest?: string | null;
      },
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
   ): Promise<"placed" | "mismatch" | "failed"> {
      if (await this.isPlaced(packageName, expected.dirName)) return "placed";
      const fetched = await this.fetchForRestore(
         packageName,
         expected,
         downloader,
      );
      if (typeof fetched === "string") return fetched;
      await this.place(fetched);
      return "placed";
   }

   /**
    * Fetch a registered version's missing folder again into staging, kept
    * only when it hashes to the published hash: a location whose content
    * has changed must not be served under the old version's name. Takes no
    * lock and places nothing: the caller places the staged tree (or discards
    * it) once it has checked, under the folder's lock, that the version still
    * wants it. `mismatch` when the location holds other content, `failed`
    * when the fetch itself failed.
    */
   async fetchForRestore(
      packageName: string,
      expected: {
         versionId: string;
         dirName: string;
         contentHash: string;
         /** The manifest it was published with, when one was kept. */
         fileManifest?: string | null;
      },
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
   ): Promise<StagedVersion | "mismatch" | "failed"> {
      let staged: StagedVersion;
      try {
         staged = await this.stage(packageName, downloader);
      } catch (err) {
         logger.warn("Could not fetch a missing version again", {
            packageName,
            versionId: expected.versionId,
            error: err,
         });
         return "failed";
      }
      // A file a link reaches is named by the content hash only by its
      // target: the kept manifest holds its content.
      const kept = decodeVersionFiles(expected.fileManifest);
      const differ =
         kept && staged.files ? versionFilesDiffer(kept, staged.files) : [];
      if (
         staged.versionId !== expected.versionId ||
         staged.contentHash !== expected.contentHash ||
         differ.length > 0
      ) {
         logger.warn(
            "A missing version's location no longer holds what was published; it stays missing",
            {
               packageName,
               versionId: expected.versionId,
               fetchedVersion: staged.versionId,
               ...(differ.length > 0
                  ? { filesDiffer: differ.slice(0, 5) }
                  : {}),
            },
         );
         await this.discard(staged);
         return "mismatch";
      }
      return staged;
   }

   /**
    * Before a package's first versioned publish: move its unversioned tree,
    * if it has one, out to `.legacy/` so `<pkg>/` can hold version folders.
    * Returns the held tree, to put back or drop when the publish ends.
    *
    * A package has at most one held tree. One a failed put-back left held is
    * still the package's unversioned tree, so it is this publish's hold too,
    * and the empty folder beside it is removed rather than held. A tree
    * installed at `<pkg>/` since (its own publisher.json) is newer, so it is
    * held and the older one dropped. Version folders beside a held tree are a
    * failed publish's uncommitted placements and are removed. Anything else
    * beside a held tree is refused, moving nothing.
    */
   async holdLegacy(packageName: string): Promise<LegacyTree | null> {
      assertSafePackageName(packageName);
      const packagePath = safeJoinUnderRoot(this.environmentPath, packageName);
      // Only a missing folder means "no tree". Any other failure (a file named
      // <pkg>, EACCES, EMFILE) throws, so the publish fails before it touches
      // the folder rather than treating an unreadable tree as absent.
      const contents = await fs.promises.readdir(packagePath).catch((err) => {
         if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
         throw err;
      });
      const prior = (await this.listHeldLegacy())
         .filter((held) => held.packageName === packageName)
         .sort(heldLastFirst);
      if (prior.length > 0) {
         // Version folders beside a held tree are a failed publish's
         // placements: a first publish holds the tree only when the package
         // has no version rows, so none of them was committed. They go, as
         // startup's cleanup removes a version folder no row owns.
         if (contents !== null && contents.length > 0) {
            const leftovers = await this.versionFoldersOnly(
               packagePath,
               contents,
            );
            if (leftovers) {
               for (const dirName of leftovers) {
                  await this.remove(packageName, dirName);
               }
               contents.length = 0;
            }
         }
         if (contents === null || contents.length === 0) {
            const [kept, ...older] = prior;
            for (const held of older) await this.dropLegacy(held);
            if (contents !== null) await fs.promises.rmdir(packagePath);
            return { packageName, heldPath: kept.heldPath };
         }
         if (!contents.includes(PACKAGE_MANIFEST_NAME)) {
            throw new Error(
               `The unversioned tree of package ${packageName} is still held in ${LEGACY_DIR_NAME}/ after a failed publish, and its folder holds files of no package. Restart the server to put the tree back, then publish again.`,
            );
         }
         for (const held of prior) await this.dropLegacy(held);
      }
      if (contents === null) return null;
      if (contents.length === 0) {
         await fs.promises.rmdir(packagePath);
         return null;
      }
      const heldPath = safeJoinUnderRoot(
         this.environmentPath,
         LEGACY_DIR_NAME,
         `${packageName}-${uuidV7()}`,
      );
      await fs.promises.mkdir(path.dirname(heldPath), { recursive: true });
      await fs.promises.rename(packagePath, heldPath);
      return { packageName, heldPath };
   }

   /**
    * Put a held unversioned tree back at `<pkg>/`, replacing whatever the
    * failed publish left there. That leftover is moved aside first and only
    * removed once the held tree is back, so a failed rename never leaves the
    * package with no tree at all.
    */
   async restoreLegacy(held: LegacyTree): Promise<void> {
      assertSafePackageName(held.packageName);
      const heldPath = this.within(LEGACY_DIR_NAME, held.heldPath);
      const packagePath = safeJoinUnderRoot(
         this.environmentPath,
         held.packageName,
      );
      let leftover: string | null = null;
      if (await exists(packagePath)) {
         leftover = safeJoinUnderRoot(
            this.environmentPath,
            STAGING_DIR_NAME,
            `${held.packageName}-${crypto.randomUUID()}`,
         );
         await fs.promises.mkdir(path.dirname(leftover), { recursive: true });
         await fs.promises.rename(packagePath, leftover);
      }
      try {
         await fs.promises.rename(heldPath, packagePath);
      } catch (err) {
         // The leftover goes back unless it is an empty folder, which would
         // only be held as the package's tree by the next publish.
         if (leftover) {
            if (await isEmptyDir(leftover)) {
               await removeQuietly(leftover);
            } else {
               await fs.promises.rename(leftover, packagePath).catch(() => {});
            }
         }
         throw err;
      }
      if (leftover) await removeQuietly(leftover);
   }

   /**
    * The entries of `<pkg>/` when every one is a version folder (a directory
    * named as `versionDirName` names one), or null when any is not.
    */
   private async versionFoldersOnly(
      packagePath: string,
      entries: string[],
   ): Promise<string[] | null> {
      for (const name of entries) {
         if (!DIR_NAME_RE.test(name)) return null;
         const stat = await fs.promises
            .lstat(path.join(packagePath, name))
            .catch(() => undefined);
         if (!stat?.isDirectory()) return null;
      }
      return entries;
   }

   /** Remove a held unversioned tree once the publish that held it commits. */
   async dropLegacy(held: LegacyTree): Promise<void> {
      await removeQuietly(this.within(LEGACY_DIR_NAME, held.heldPath));
   }

   /**
    * Startup cleanup, before anything loads. `versionedPackages` maps each
    * package that has registry rows to the folder names those rows own; it
    * is the only thing that says a folder belongs to a version.
    *
    *  - A held legacy tree is dropped if its package has versions (its first
    *    versioned publish committed before the crash), or if `<pkg>/` holds a
    *    tree of its own (a publisher.json: installed since it was held), and
    *    put back otherwise. Of several held for one package, only the one held
    *    last is put back (see heldLastFirst).
    *  - In a versioned package's folder, a version folder with no row is
    *    removed: a placement whose publish never committed. Folders of
    *    packages with no version rows are never touched there, since those
    *    hold unversioned packages.
    *  - With `packagesWithRows` (every package that has a package row), a
    *    package folder none owns is removed when it holds only version
    *    folders, each with a publisher.json, and no publisher.json of its
    *    own: a new package's first publish placed it and crashed before its
    *    commit wrote the rows. A real package always has its own
    *    publisher.json, and a symlink (an older release's watch mount) is
    *    never touched.
    *  - Last, a pending placement's marker goes once a row owns its folder
    *    or the folder is known to be gone, and is kept otherwise.
    */
   async cleanup(
      versionedPackages: Map<string, Set<string>>,
      packagesWithRows?: Set<string>,
   ): Promise<void> {
      const allHeld = (await this.listHeldLegacy()).sort(heldLastFirst);
      const newest = new Map<string, (typeof allHeld)[number]>();
      for (const held of allHeld) {
         if (!newest.has(held.packageName)) {
            newest.set(held.packageName, held);
         }
      }
      for (const held of allHeld) {
         try {
            if (
               versionedPackages.has(held.packageName) ||
               newest.get(held.packageName) !== held ||
               (await exists(
                  path.join(
                     safeJoinUnderRoot(this.environmentPath, held.packageName),
                     PACKAGE_MANIFEST_NAME,
                  ),
               ))
            ) {
               await this.dropLegacy(held);
            } else {
               logger.warn(
                  "Putting back an unversioned package tree a crashed first versioned publish left aside",
                  { packageName: held.packageName },
               );
               await this.restoreLegacy(held);
            }
         } catch (err) {
            logger.warn("Could not settle a held unversioned package tree", {
               packageName: held.packageName,
               error: err,
            });
         }
      }

      for (const [packageName, owned] of versionedPackages) {
         let entries: fs.Dirent[];
         try {
            assertSafePackageName(packageName);
            entries = await fs.promises.readdir(
               safeJoinUnderRoot(this.environmentPath, packageName),
               { withFileTypes: true },
            );
         } catch {
            continue;
         }
         for (const entry of entries) {
            if (!entry.isDirectory() || owned.has(entry.name)) continue;
            if (!DIR_NAME_RE.test(entry.name)) continue;
            logger.info("Removing a version folder no published version owns", {
               packageName,
               dirName: entry.name,
            });
            await this.remove(packageName, entry.name);
         }
      }

      if (packagesWithRows)
         await this.removeUnownedPlacements(packagesWithRows);
      await this.settleResolvedPlacements(versionedPackages);
   }

   /**
    * See cleanup: each pending placement's marker goes once its placement is
    * settled, its row found or its folder known to be gone. Not before: a
    * boot cut earlier leaves the marker for the next boot's check (#2345).
    */
   private async settleResolvedPlacements(
      versionedPackages: Map<string, Set<string>>,
   ): Promise<void> {
      for (const [packageName, phases] of await readPendingPlacements(
         this.environmentPath,
      )) {
         for (const dirName of phases.keys()) {
            try {
               if (
                  versionedPackages.get(packageName)?.has(dirName) ||
                  (await isAbsent(this.versionPath(packageName, dirName)))
               ) {
                  await this.settle(packageName, dirName);
               }
            } catch (err) {
               logger.warn("Could not settle a pending placement's marker", {
                  packageName,
                  dirName,
                  error: err,
               });
            }
         }
      }
   }

   /** See cleanup: a crashed first publish's folder, with no package row. */
   private async removeUnownedPlacements(
      packagesWithRows: Set<string>,
   ): Promise<void> {
      let entries: fs.Dirent[];
      try {
         entries = await fs.promises.readdir(this.environmentPath, {
            withFileTypes: true,
         });
      } catch {
         return;
      }
      const held = new Set([...packagesWithRows].map(packageKeyOf));
      for (const entry of entries) {
         const name = entry.name;
         // A symlink is an older release's watch mount, and a dot-folder the
         // server's own.
         if (!entry.isDirectory() || name.startsWith(".")) continue;
         if (held.has(packageKeyOf(name))) continue;
         try {
            assertSafePackageName(name);
            const packagePath = safeJoinUnderRoot(this.environmentPath, name);
            const inside = await fs.promises.readdir(packagePath);
            if (inside.length === 0 || inside.includes(PACKAGE_MANIFEST_NAME)) {
               continue;
            }
            if (!(await this.versionFoldersOnly(packagePath, inside))) continue;
            let placed = true;
            for (const dirName of inside) {
               if (
                  !(await exists(
                     path.join(packagePath, dirName, PACKAGE_MANIFEST_NAME),
                  ))
               ) {
                  placed = false;
                  break;
               }
            }
            if (!placed) continue;
            logger.info(
               "Removing a package folder a first publish placed and never committed",
               { packageName: name, versionFolders: inside },
            );
            await this.removePackage(name);
         } catch (err) {
            logger.warn("Could not check a package folder no row owns", {
               packageName: name,
               error: err,
            });
         }
      }
   }

   private async listHeldLegacy(): Promise<HeldTree[]> {
      const legacyRoot = safeJoinUnderRoot(
         this.environmentPath,
         LEGACY_DIR_NAME,
      );
      let names: string[];
      try {
         names = await fs.promises.readdir(legacyRoot);
      } catch {
         return [];
      }
      const held: HeldTree[] = [];
      for (const name of names) {
         // `<pkg>-<uuid>`: a v4 UUID is 36 characters.
         const packageName = name.slice(0, -37);
         if (name.charAt(name.length - 37) !== "-" || packageName === "") {
            continue;
         }
         try {
            assertSafePackageName(packageName);
         } catch {
            continue;
         }
         const heldPath = safeJoinUnderRoot(legacyRoot, name);
         const stat = await fs.promises.lstat(heldPath).catch(() => undefined);
         if (!stat) continue;
         held.push({
            packageName,
            heldPath,
            mtimeMs: stat.mtimeMs,
            id: name.slice(-36),
         });
      }
      return held;
   }
}

/**
 * The version a tree declares, from its publisher.json: the publish takes no
 * version of its own, so this is the only place one comes from.
 */
export async function readManifestVersion(
   packagePath: string,
): Promise<{ versionId: string; description: string | null }> {
   let read: PackageManifestRead;
   try {
      read = await readPackageManifest(packagePath);
   } catch {
      read = { problem: "unreadable", message: "" };
   }
   // A manifest that links out, to anything or nothing, reads as no manifest
   // at all.
   if ("problem" in read && read.problem === "unreadable") {
      throw new PackageVersionError(
         "PACKAGE_VERSION_MISSING",
         `The package has no ${PACKAGE_MANIFEST_NAME}, so it declares no version. Add one with a "version" field (for example "1.0.0") to publish it.`,
      );
   }
   // One the load refuses is refused here too, as the load words it.
   if ("problem" in read) {
      throw new PackageVersionError(
         "PACKAGE_VERSION_INVALID",
         read.problem === "not_json"
            ? `The package's ${PACKAGE_MANIFEST_NAME} is not valid JSON, so its version cannot be read.`
            : `${read.message} Its version cannot be read.`,
      );
   }
   const fields = read.manifest;
   const version = fields.version;
   if (version === undefined || version === null || version === "") {
      throw new PackageVersionError(
         "PACKAGE_VERSION_MISSING",
         `The package's ${PACKAGE_MANIFEST_NAME} has no "version". Set one (for example "1.0.0") to publish it; bump it for every release.`,
      );
   }
   if (typeof version !== "string" || !isSemver(version)) {
      throw new PackageVersionError(
         "PACKAGE_VERSION_INVALID",
         `The "version" in the package's ${PACKAGE_MANIFEST_NAME} (${JSON.stringify(version)}) is not a semantic version such as "1.2.0" or "1.2.0-rc1".`,
      );
   }
   return {
      versionId: version,
      description:
         typeof fields.description === "string" ? fields.description : null,
   };
}

/** A held tree as listed from `.legacy/`: its UUID and its folder's mtime. */
type HeldTree = LegacyTree & { mtimeMs: number; id: string };

/**
 * A UUIDv7: 48 bits of Unix milliseconds, then random bits. Lower-case hex,
 * so names compare in the order they were made. A held tree's name carries
 * one: its folder's mtime does not change when it is renamed into place, so
 * only the name says when it was held.
 */
export function uuidV7(nowMs: number = Date.now()): string {
   const bytes = crypto.randomBytes(16);
   bytes.writeUIntBE(nowMs, 0, 6);
   bytes[6] = (bytes[6] & 0x0f) | 0x70;
   bytes[8] = (bytes[8] & 0x3f) | 0x80;
   const hex = bytes.toString("hex");
   return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/**
 * Held trees, the one held last first: by name for a v7 UUID, which every
 * hold writes from this release on, and below those, by mtime as before,
 * for the v4 UUID an older release wrote.
 */
function heldLastFirst(a: HeldTree, b: HeldTree): number {
   const aV7 = a.id.charAt(14) === "7";
   const bV7 = b.id.charAt(14) === "7";
   if (aV7 !== bV7) return aV7 ? -1 : 1;
   if (aV7) return a.id < b.id ? 1 : a.id > b.id ? -1 : 0;
   return b.mtimeMs - a.mtimeMs;
}

async function isEmptyDir(target: string): Promise<boolean> {
   const entries = await fs.promises.readdir(target).catch(() => null);
   return entries !== null && entries.length === 0;
}

function assertSafeDirName(dirName: string): void {
   if (!DIR_NAME_RE.test(dirName) || dirName.indexOf("..") !== -1) {
      throw new Error(`Not a version folder name: ${JSON.stringify(dirName)}`);
   }
}

async function exists(target: string): Promise<boolean> {
   return fs.promises
      .lstat(target)
      .then(() => true)
      .catch(() => false);
}

/**
 * Whether `target` is known to be gone: a read that fails for any reason
 * but ENOENT (a permission error) leaves it unknown, so not absent.
 */
async function isAbsent(target: string): Promise<boolean> {
   return fs.promises.lstat(target).then(
      () => false,
      (err: unknown) => (err as NodeJS.ErrnoException)?.code === "ENOENT",
   );
}

async function removeQuietly(target: string): Promise<void> {
   await fs.promises
      .rm(target, { recursive: true, force: true })
      .catch((err) =>
         logger.warn(`Failed to remove ${target}`, { error: err }),
      );
}
