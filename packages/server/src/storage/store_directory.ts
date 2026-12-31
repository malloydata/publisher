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
import { settings } from "../settings";

/**
 * The one place inside `publisher_data/` a store may be: a disk mounted there
 * is not a package copy, so the reset and a set-aside leave it alone.
 */
export const STORE_IN_DATA = ".store";

const DB = "publisher.db";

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

/** Proposed names: neither code is signed yet. */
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

/** `p` as the filesystem names it, through links and letter case; itself when it does not exist. */
function real(p: string): string {
   try {
      return fs.realpathSync.native(p);
   } catch {
      return path.resolve(p);
   }
}

/** Whether both paths name one existing folder, whatever case each was written in. */
function sameFolder(a: string, b: string): boolean {
   if (real(a) === real(b)) return true;
   try {
      // bigint: an inode above 2^53 does not survive a number.
      const [x, y] = [
         fs.statSync(a, { bigint: true }),
         fs.statSync(b, { bigint: true }),
      ];
      return x.dev === y.dev && x.ino === y.ino;
   } catch {
      return false;
   }
}

/** Whether `child` is `parent` or under it, both resolved. */
function isWithin(child: string, parent: string): boolean {
   const relative = path.relative(real(parent), real(child));
   return (
      relative === "" ||
      (!relative.startsWith("..") && !path.isAbsolute(relative))
   );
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
 * `publisher_data/` other than {@link STORE_IN_DATA}. A store kept in the
 * server root is not checked: nothing changed for it.
 */
export function prepareStoreDirectory(places: StorePlaces): {
   created: boolean;
} {
   const { directory, root } = places;
   if (directory === root || sameFolder(directory, root))
      return { created: false };
   const data = path.join(root, PUBLISHER_DATA_DIR);
   if (isWithin(directory, data) && !storeIsInData(places)) {
      throw new StoreDirectoryError(
         "PUBLISHER_STORE_DIRECTORY_UNUSABLE",
         `${directory} is inside ${PUBLISHER_DATA_DIR}/, where every folder is an environment's or Publisher's own. The one place for a store there is ${PUBLISHER_DATA_DIR}/${STORE_IN_DATA}; any directory outside ${PUBLISHER_DATA_DIR}/ works too.`,
      );
   }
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
 * Refuse to start on an empty store beside package folders. With
 * `store.directory` set and no publisher.db in it, the package folders under
 * `publisher_data/` belong to a store that is somewhere else (a path that
 * changed or was mistyped, a store left in the server root, a disk that came
 * back empty), and a start on an empty one treats them as left over. A first
 * start, with no package folder, goes on. A store kept in the server root is
 * not checked: nothing changed for it.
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
   const found = packageFolders(path.join(root, PUBLISHER_DATA_DIR), isBuiltin);
   if (found.length === 0) return;
   const shown = found.slice(0, 5).join(", ");
   const more = found.length > 5 ? `, and ${found.length - 5} more` : "";
   const atRoot = fs.existsSync(path.join(root, DB));
   throw new StoreDirectoryError(
      "PUBLISHER_STORE_NOT_MOVED",
      `${directory} holds no publisher.db, and ${PUBLISHER_DATA_DIR}/ holds package folders that a store describes (${shown}${more}). Publisher moves no store by itself and does not start on an empty one beside them. ` +
         (atRoot
            ? `There is a publisher.db in the server root ${root}: stop the server, move publisher.db, its .wal and .unusable/ into ${directory}, and start again. `
            : `Check that store.directory names the directory you meant and that its disk is mounted, or move publisher.db and its .wal there, and start again. `) +
         `If that store is gone for good, move those folders out of ${PUBLISHER_DATA_DIR}/ first.`,
   );
}
