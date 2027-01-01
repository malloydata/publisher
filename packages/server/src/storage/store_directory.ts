// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where publisher.db lives (`store.directory`): the server root unless the
 * setting names another directory. The store's log, the store set aside
 * (`.unusable/`) and its lock are in the same directory; everything under
 * `publisher_data/` stays in the server root.
 *
 * Publisher moves no store by itself. A start checks the place it was given
 * ({@link prepareStoreDirectory}) and refuses to open an empty store beside
 * package folders that another store describes ({@link refuseStoreNotMoved}).
 */

import fs from "fs";
import path from "path";
import { PUBLISHER_DATA_DIR } from "../constants";
import { errorCodeOf } from "../error_code";
import { logger } from "../logger";
import { settings } from "../settings";
import { deleteDerivedFiles, derivedFileOf } from "./derived_file_names";

/**
 * The one place inside `publisher_data/` a store may be: a disk mounted there
 * is not a package copy, so the reset and a set-aside leave it alone.
 */
export const STORE_IN_DATA = ".store";

const DB = "publisher.db";
/** The journal of a set-aside that has not finished, from the store's directory. */
const UNFINISHED_SET_ASIDE = path.join(".unusable", "in-progress.json");

/** The store's directory, and the server root that holds `publisher_data/`. */
export interface StorePlaces {
   /** Holds publisher.db, its log, `.unusable/` and the set-aside lock. */
   readonly directory: string;
   /** The server root: `publisher_data/` is under it. */
   readonly root: string;
}

/** The places of a store kept in the server root, or in `directory`. */
export function storePlaces(root: string, directory = root): StorePlaces {
   return { directory, root };
}

/**
 * The store's places under the settings in force. A relative
 * `store.directory` is read from the server root.
 */
export function configuredStorePlaces(root: string): StorePlaces {
   const named = settings.get("store.directory");
   return storePlaces(root, named ? path.resolve(root, named) : root);
}

/** The codes a startup failure names, signed for 0.33.0. */
type StoreDirectoryCode =
   | "PUBLISHER_STORE_DIRECTORY_UNUSABLE"
   | "PUBLISHER_STORE_NOT_MOVED";

/**
 * The start cannot use the directory `store.directory` names. Startup fails
 * with the code and what to do; nothing was created, moved or removed.
 */
export class StoreDirectoryError extends Error {
   constructor(
      readonly code: StoreDirectoryCode,
      problem: string,
   ) {
      super(`store.directory cannot be used (${code}): ${problem}`);
      this.name = "StoreDirectoryError";
   }
}

/**
 * `p` as the filesystem names it, through links and letter case. A path that
 * does not exist yet is its nearest folder that does, resolved, with the
 * missing names added: so a folder to be created and its existing
 * neighbours are spelled the same way, whatever link reaches them.
 */
function real(p: string): string {
   const resolved = path.resolve(p);
   try {
      return fs.realpathSync.native(resolved);
   } catch {
      const parent = path.dirname(resolved);
      if (parent === resolved) return resolved;
      return path.join(real(parent), path.basename(resolved));
   }
}

/**
 * Whether both paths name one folder, whatever link or spelling each was
 * written in: by the resolved path, or by the disk's own number for the
 * folder. A disk that gives no number (0, on some Windows disks) says
 * nothing that way.
 */
export function sameFolder(a: string, b: string): boolean {
   if (real(a) === real(b)) return true;
   try {
      // bigint: a file number above 2^53 is rounded as a number.
      const [x, y] = [
         fs.statSync(a, { bigint: true }),
         fs.statSync(b, { bigint: true }),
      ];
      return x.ino !== 0n && x.dev === y.dev && x.ino === y.ino;
   } catch {
      return false;
   }
}

/** Whether `child` is `parent` or under it, as the two resolved paths are spelled. */
function isWithin(child: string, parent: string): boolean {
   const relative = path.relative(real(parent), real(child));
   // Only `..` itself leads out: a name may begin with two dots.
   const leadsOut = relative === ".." || relative.startsWith(`..${path.sep}`);
   return !leadsOut && !path.isAbsolute(relative);
}

/**
 * Whether the folder `directory`, which exists, is `parent` or under it as
 * the disk has them: each folder up from it is compared with `parent`
 * ({@link sameFolder}). Which spellings are one folder is the disk's rule
 * (letter case, and more than that), and a folder that did not exist had no
 * spelling to compare, so this is asked again once it is there.
 */
function isWithinOnDisk(directory: string, parent: string): boolean {
   if (!fs.existsSync(parent)) return false;
   for (let at = real(directory); ; at = path.dirname(at)) {
      if (sameFolder(at, parent)) return true;
      if (path.dirname(at) === at) return false;
   }
}

/**
 * Whether the store's directory is the allowed place inside this root's
 * `publisher_data/`, {@link STORE_IN_DATA}.
 */
export function storeIsInData(places: StorePlaces): boolean {
   const allowed = path.join(places.root, PUBLISHER_DATA_DIR, STORE_IN_DATA);
   return (
      places.directory !== places.root &&
      (real(places.directory) === real(allowed) ||
         sameFolder(places.directory, allowed))
   );
}

/**
 * Check the store's directory before any store opens, and create its last
 * folder when only that is missing. Throws {@link StoreDirectoryError} for a
 * missing parent (usually a disk that is not mounted), a path that is not a
 * folder, a folder the server cannot write, and any place inside
 * `publisher_data/` other than {@link STORE_IN_DATA}: by its spelling before
 * anything is created, and by the disk once the folder exists, which removes
 * a folder this call made there. A store kept in the server root is not
 * checked: nothing changed for it.
 */
export function prepareStoreDirectory(places: StorePlaces): {
   created: boolean;
} {
   const { directory, root } = places;
   if (directory === root || sameFolder(directory, root))
      return { created: false };
   const data = path.join(root, PUBLISHER_DATA_DIR);
   const insideData = () =>
      new StoreDirectoryError(
         "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
         `${directory} is inside ${PUBLISHER_DATA_DIR}/, where every folder is an environment's or Publisher's own. The one place for a store there is ${PUBLISHER_DATA_DIR}/${STORE_IN_DATA}, a folder named exactly that and not a link to another place in ${PUBLISHER_DATA_DIR}/; any directory outside ${PUBLISHER_DATA_DIR}/ works too.`,
      );
   if (isWithin(directory, data) && !storeIsInData(places)) throw insideData();
   let created = false;
   const parent = path.dirname(directory);
   // publisher_data is Publisher's own folder, which a first start has not
   // made yet: the last folder of the path is then still the only one new.
   if (storeIsInData(places)) fs.mkdirSync(data, { recursive: true });
   if (!fs.existsSync(directory)) {
      if (!fs.existsSync(parent)) {
         throw new StoreDirectoryError(
            "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
            `its parent ${parent} does not exist. Publisher creates only the last folder of the path: a missing parent is usually a disk that is not mounted. Mount it, or create ${parent}, and start again.`,
         );
      }
      try {
         fs.mkdirSync(directory);
         created = true;
      } catch (error) {
         throw new StoreDirectoryError(
            "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
            `${directory} could not be created (${(error as NodeJS.ErrnoException).code ?? "error"}). Give the server's user the right to write in ${parent}, or create the folder, and start again.`,
         );
      }
   }
   // The folder exists now, so the disk can say where it is: a name it reads
   // as publisher_data is publisher_data, and a start would reset it. The
   // reset and a set-aside spare the entry named exactly `.store`, so that
   // entry, and not a link, is what the allowed place has to be on disk.
   const allowedOnDisk = () =>
      storeIsInData(places) &&
      fs.readdirSync(data).includes(STORE_IN_DATA) &&
      !fs.lstatSync(path.join(data, STORE_IN_DATA)).isSymbolicLink();
   if (isWithinOnDisk(directory, data) && !allowedOnDisk()) {
      if (created) {
         try {
            fs.rmdirSync(directory);
         } catch {
            // Something was written there since: it stays, and the start
            // still fails for the place.
         }
      }
      throw insideData();
   }
   if (!fs.statSync(directory).isDirectory()) {
      throw new StoreDirectoryError(
         "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
         `${directory} is not a folder. Name the folder that holds publisher.db, not the file.`,
      );
   }
   try {
      fs.accessSync(directory, fs.constants.W_OK | fs.constants.X_OK);
   } catch {
      throw new StoreDirectoryError(
         "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
         `the server's user cannot write in ${directory}. Give it that right and start again.`,
      );
   }
   return { created };
}

/** A few of the package folders under `data`, as `<environment>/<package>`; dot names are Publisher's own. */
function packageFolders(
   data: string,
   isBuiltin: (dir: string) => boolean,
): string[] {
   const folders = (dir: string): string[] => {
      try {
         return fs
            .readdirSync(dir, { withFileTypes: true })
            .filter((e) => e.isDirectory() && !e.name.startsWith("."))
            .map((e) => e.name)
            .sort();
      } catch {
         return [];
      }
   };
   const found: string[] = [];
   for (const environment of folders(data)) {
      const environmentDir = path.join(data, environment);
      if (isBuiltin(environmentDir)) continue;
      for (const name of folders(environmentDir)) {
         found.push(`${environment}/${name}`);
      }
   }
   return found;
}

/**
 * Refuse to start on an empty store when another store describes this root.
 * With `store.directory` set and no publisher.db in it, a publisher.db in
 * the server root, or a package folder under `publisher_data/`, belongs to a
 * store that is somewhere else (left in the root, a path that changed or was
 * mistyped, a disk that came back empty). A start on an empty one hides what
 * the first holds, and treats the folders as left over. Either one refuses:
 * a server whose packages are read from their source has a store and no
 * package folder. A first start, with neither, goes on. A store kept in the
 * server root is not checked: nothing changed for it.
 *
 * `isBuiltin` says whether an environment folder is Publisher's own.
 */
export function refuseStoreNotMoved(
   places: StorePlaces,
   isBuiltin: (environmentDir: string) => boolean,
): void {
   const { directory, root } = places;
   if (directory === root || sameFolder(directory, root)) return;
   if (fs.existsSync(path.join(directory, DB))) return;
   const atRoot = fs.existsSync(path.join(root, DB));
   const found = packageFolders(path.join(root, PUBLISHER_DATA_DIR), isBuiltin);
   if (!atRoot && found.length === 0) return;
   const shown = found.slice(0, 5).join(", ");
   const more = found.length > 5 ? `, and ${found.length - 5} more` : "";
   const folders =
      found.length > 0
         ? `${PUBLISHER_DATA_DIR}/ holds package folders that a store describes (${shown}${more})`
         : "";
   const unfinished = fs.existsSync(path.join(root, UNFINISHED_SET_ASIDE))
      ? `An earlier start began setting the root's store aside and did not finish: ${path.join(root, UNFINISHED_SET_ASIDE)} is its journal, and part of that store may be under ${path.join(root, path.dirname(UNFINISHED_SET_ASIDE))}. Put those files back or discard them, and delete the journal, before moving anything. `
      : "";
   const gone = [
      ...(atRoot ? ["move that publisher.db and its .wal away"] : []),
      ...(found.length > 0
         ? [`move those folders out of ${PUBLISHER_DATA_DIR}/`]
         : []),
   ].join(" and ");
   const what = [
      ...(atRoot ? ["the server root holds one"] : []),
      ...(folders ? [folders] : []),
   ].join(", and ");
   throw new StoreDirectoryError(
      "PUBLISHER_STORE_NOT_MOVED",
      `${directory} holds no publisher.db, and ${what}. Publisher moves no store by itself and does not start on an empty one beside another store's files. ${unfinished}` +
         (atRoot
            ? `There is a publisher.db in the server root ${root}: stop the server, move publisher.db, its .wal and .unusable/ into ${directory} (publisher.db.derived too, or the search indexes are built anew), and start again. `
            : `Check that store.directory names the directory you meant and that its disk is mounted, or move publisher.db and its .wal there, and start again. `) +
         `If that store is gone for good, ${gone} first.`,
   );
}

/**
 * Delete a search index's file left in the server root when the store was
 * moved to `store.directory`. It holds values read from databases, and the
 * index beside the store is made again without it. One beside a publisher.db
 * is that store's, and stays. One that cannot be deleted costs a warning and
 * never the start.
 */
export async function deleteIndexLeftInRoot({
   root,
   directory,
}: StorePlaces): Promise<void> {
   if (sameFolder(directory, root) || fs.existsSync(path.join(root, DB))) {
      return;
   }
   try {
      await deleteDerivedFiles(derivedFileOf(path.join(root, DB)));
   } catch (error) {
      logger.warn(
         `${path.basename(derivedFileOf(DB))} in the server root is left from a store that moved and could not be deleted. It can hold values read from databases: delete it by hand`,
         { code: "derived_store_left_in_root", errorCode: errorCodeOf(error) },
      );
   }
}
