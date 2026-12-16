// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A store that lost rows its package files still hold (#2345).
 *
 * publisher.db keeps its commits in `publisher.db.wal` until a checkpoint
 * writes them into the main file. A WAL that is missing (a copy or restore
 * that took `publisher.db` alone, after a crash) or torn (a partial write)
 * opens as a store that is empty, or that stops where the log was cut, and
 * the server boots ready on it. The package files under `publisher_data/`
 * are not in that log, so they outlive it: a package folder no row names is
 * the trace such a loss leaves. This module finds those folders.
 *
 * It reports; it refuses nothing. A boot that finds them still serves what
 * the store holds. What it changes is the crash cleanup: when the store
 * looks reset ({@link looksReset}), the folders no row owns are kept rather
 * than removed, so the files stay to publish again.
 */

import fs from "fs";
import path from "path";
import { PACKAGE_MANIFEST_NAME, PUBLISHER_DATA_DIR } from "../constants";

/** The stable code of the log line and of each `/status` `loadErrors` entry. */
export const STORE_ROWS_MISSING_CODE = "store_rows_missing";
/** The `codes` entry on a `/status` `loadErrors` entry (the load codes' spelling). */
export const STORE_ROWS_MISSING_LOAD_CODE = "store-rows-missing";

/** A package folder under `publisher_data/` that no row names. */
export interface RowlessPackageFolder {
   environment: string;
   package: string;
   /** Whether the store has no row for the environment either. */
   environmentMissing: boolean;
   /** Version folders holding a publisher.json; 0 for an unversioned tree. */
   versionFolders: number;
}

/** The names the store and the config account for, by environment. */
export type KnownPackages = ReadonlyMap<string, ReadonlySet<string>>;

/**
 * Every package folder under `<root>/publisher_data/` that neither the store
 * (`stored`) nor the config (`configured`) names. A package folder is a
 * directory holding a publisher.json, or version folders that each hold one;
 * a symlink (a watch mount), a dot-folder (the server's own) and anything
 * else are not. `ignoredEnvironments` are skipped whole (the built-in one).
 */
export async function findRowlessPackageFolders(
   root: string,
   stored: KnownPackages,
   configured: KnownPackages,
   ignoredEnvironments: ReadonlySet<string> = new Set(),
): Promise<RowlessPackageFolder[]> {
   const data = path.join(root, PUBLISHER_DATA_DIR);
   const found: RowlessPackageFolder[] = [];
   for (const environment of await directories(data)) {
      if (ignoredEnvironments.has(environment)) continue;
      const storedPackages = stored.get(environment);
      const configuredPackages = configured.get(environment);
      const environmentDir = path.join(data, environment);
      for (const packageName of await directories(environmentDir)) {
         if (
            storedPackages?.has(packageName) ||
            configuredPackages?.has(packageName)
         )
            continue;
         const versionFolders = await packageShape(
            path.join(environmentDir, packageName),
         );
         if (versionFolders === undefined) continue;
         found.push({
            environment,
            package: packageName,
            environmentMissing:
               storedPackages === undefined && configuredPackages === undefined,
            versionFolders,
         });
      }
   }
   return found;
}

/**
 * Whether `found` is the trace of a store that lost committed rows, rather
 * than of what a store that lost nothing also leaves:
 *
 * - a first publish that placed its single version folder and died before
 *   its row committed (a crash, so the store opens with a log, `unclean`);
 * - an unversioned package folder (the layout before versions) whose
 *   package failed to load and was then deleted: that delete keeps the
 *   folder, and a later boot finds it with no row after any close.
 *
 * So an unversioned folder counts only when the store has no row for its
 * environment either. Of the versioned ones: more than one, or one holding
 * more than one version, or any when the store opened with no write-ahead
 * log although a previous process had written it (`previousClose`
 * `no_wal`: a crash always leaves one, so its rows were lost with it).
 */
export function looksReset(
   found: readonly RowlessPackageFolder[],
   previousClose: "none" | "no_wal" | "unclean" | null,
): boolean {
   const evidence = lostRowFolders(found);
   if (evidence.length === 0) return false;
   return (
      evidence.length > 1 ||
      previousClose === "no_wal" ||
      evidence.some((f) => f.environmentMissing || f.versionFolders > 1)
   );
}

/**
 * The folders of `found` a lost row can explain, and so the ones reported:
 * not an unversioned folder whose environment still has its row, which a
 * delete keeps whatever the store did (see {@link looksReset}).
 */
export function lostRowFolders(
   found: readonly RowlessPackageFolder[],
): RowlessPackageFolder[] {
   return found.filter((f) => f.environmentMissing || f.versionFolders > 0);
}

/** The operator's message for one folder, for its `/status` entry. */
export function rowsMissingMessage(folder: RowlessPackageFolder): string {
   const where = `${PUBLISHER_DATA_DIR}/${folder.environment}/${folder.package}`;
   const what = folder.environmentMissing
      ? `publisher.db has no row for environment '${folder.environment}' or package '${folder.package}'`
      : `publisher.db has no row for package '${folder.package}'`;
   return (
      `${what}, though its files are in ${where}: the store lost rows its ` +
      `write-ahead log held (publisher.db.wal missing or torn), so the ` +
      `package is not served. Its files are kept. Restore publisher.db ` +
      `together with its .wal from a backup, or publish the package again ` +
      `(creating its environment first if it is gone); ` +
      `see docs/upgrading-to-0.26.md. [${STORE_ROWS_MISSING_LOAD_CODE}]`
   );
}

async function directories(dir: string): Promise<string[]> {
   let entries: fs.Dirent[];
   try {
      entries = await fs.promises.readdir(dir, { withFileTypes: true });
   } catch {
      return [];
   }
   return entries
      .filter((e) => e.isDirectory() && !e.name.startsWith("."))
      .map((e) => e.name)
      .sort();
}

/**
 * How many version folders a package folder holds (0 for an unversioned
 * tree with its own publisher.json), or undefined when it is not one.
 */
async function packageShape(dir: string): Promise<number | undefined> {
   if (await exists(path.join(dir, PACKAGE_MANIFEST_NAME))) return 0;
   let versions = 0;
   for (const name of await directories(dir)) {
      if (await exists(path.join(dir, name, PACKAGE_MANIFEST_NAME))) versions++;
   }
   return versions > 0 ? versions : undefined;
}

function exists(file: string): Promise<boolean> {
   return fs.promises
      .access(file)
      .then(() => true)
      .catch(() => false);
}
