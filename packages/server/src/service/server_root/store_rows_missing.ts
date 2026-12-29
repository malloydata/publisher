// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A store that lost rows its package files still hold (#2345).
 *
 * publisher.db keeps its commits in `publisher.db.wal` until a checkpoint
 * writes them into the main file. A WAL that is missing (a copy or restore
 * that took `publisher.db` alone, after a crash) or torn (a partial write)
 * opens as a store that is empty, or that stops where the log was cut, with
 * nothing in the open itself to say so. The package files under
 * `publisher_data/` are not in that log, so they outlive it: a package folder
 * no row names is the trace such a loss leaves. This module finds those
 * folders.
 *
 * A boot that finds them refuses to start (0.27.0; 0.26.2 only reported
 * them): serving the store as it opened would serve an emptied server and
 * let the crash cleanup remove the very folders that are left of it. The
 * refusal is {@link StoreRowsMissingError}, before any folder is touched.
 */

import fs from "fs";
import path from "path";
import { PACKAGE_MANIFEST_NAME, PUBLISHER_DATA_DIR } from "../../constants";
import { packageKeyOf } from "../core/registry_keys";
import { BUILTIN_MARKER, takesBuiltinName } from "../logs/builtin_environment";
import { readPendingPlacements } from "../versions/version_store";

/** The stable code of the refusal, on its log line and in its message. */
const STORE_ROWS_MISSING_CODE = "store_rows_missing";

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
type KnownPackages = ReadonlyMap<string, ReadonlySet<string>>;

/** How the previous process left publisher.db (StorageManager's PreviousClose). */
type PreviousCloseState = "none" | "no_wal" | "unclean" | null;

/**
 * Whether the rows this boot reads say what committed: not after an open
 * with no write-ahead log (`no_wal`), which a clean close and a copy that
 * left its log behind both leave, so a commit the log held may be missing.
 * After a replayed log, or on a catalog with no such log, they do.
 */
export function rowsAreAuthoritative(
   previousClose: PreviousCloseState,
): boolean {
   return previousClose !== "no_wal";
}

/**
 * The packages the config accounts for on this boot: those the boot's path
 * registers from it. A boot that restores from the store (it holds an
 * operator's environment row) registers stored packages only, so a configured
 * package then has nothing but its row to stand on. The exception is a
 * configured environment named for the built-in one with no stored row of
 * that name, which such a boot adds from the config.
 */
export function configuredOnThisBoot(
   configured: readonly {
      name: string;
      packages: readonly { name: string }[];
   }[],
   restoresFromStore: boolean,
   storedEnvironments: readonly string[],
): Map<string, Set<string>> {
   const added = restoresFromStore
      ? configured.filter(
           (e) =>
              takesBuiltinName(e.name) &&
              !storedEnvironments.some((name) => takesBuiltinName(name)),
        )
      : configured;
   return new Map(
      added.map((e) => [e.name, new Set(e.packages.map((p) => p.name))]),
   );
}

/**
 * Every package folder under `<root>/publisher_data/` that the store
 * (`stored`) has no row for, and that this boot's config (`configured`) does
 * not account for (see below). A package folder is a
 * directory holding a publisher.json, or version folders that each hold one;
 * a symlink (an older release's watch mount), a dot-folder (the server's own: staging, a
 * delete's or a create's folder set aside) and anything else are not, and
 * neither is a version folder with a pending placement's marker under
 * `.staging/.placing/`: a `placing` one provably never committed, and a
 * `committing` one is the recovery check's ({@link findCommittingPlacements}).
 * A configured package counts
 * only with more than one version folder: this boot's publish of it places
 * one, and would take over a folder holding others. The built-in
 * environment's directory (it holds the {@link BUILTIN_MARKER}) is skipped
 * whole: its rows are written afresh on every boot. An environment a user named `logs` holds
 * no marker.
 */
export async function findRowlessPackageFolders(
   root: string,
   stored: KnownPackages,
   configured: KnownPackages,
): Promise<RowlessPackageFolder[]> {
   const data = path.join(root, PUBLISHER_DATA_DIR);
   const found: RowlessPackageFolder[] = [];
   for (const environment of await directories(data)) {
      const environmentDir = path.join(data, environment);
      if (await exists(path.join(environmentDir, BUILTIN_MARKER))) continue;
      const storedPackages = stored.get(environment);
      const storedKeys = new Set([...(storedPackages ?? [])].map(packageKeyOf));
      const configuredPackages = configured.get(environment);
      const pending = await readPendingPlacements(environmentDir);
      for (const packageName of await directories(environmentDir)) {
         if (storedKeys.has(packageKeyOf(packageName))) continue;
         const versionFolders = await packageShape(
            path.join(environmentDir, packageName),
            new Set(pending.get(packageName)?.keys() ?? []),
         );
         if (versionFolders === undefined) continue;
         // A configured package this boot publishes again from the config:
         // that publish places one version, and takes over a folder holding
         // others, which only the API could have published.
         if (configuredPackages?.has(packageName) && versionFolders <= 1) {
            continue;
         }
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
 * `folder`, an environment's, as the disk spells it. On a case-insensitive
 * file system environments whose names differ only in letter case share one
 * folder, named after whichever was made first, which may be deleted since.
 */
export async function folderOnDisk(folder: string): Promise<string> {
   const parent = path.dirname(folder);
   const folded = path.basename(folder).toLowerCase();
   const id = await folderId(folder);
   if (id === undefined) return folder;
   for (const name of await directories(parent)) {
      if (name.toLowerCase() !== folded) continue;
      const onDisk = path.join(parent, name);
      if ((await folderId(onDisk)) === id) return onDisk;
   }
   return folder;
}

/** A folder's device and inode, as bigints (Windows needs them); undefined when it is not there. */
function folderId(folder: string): Promise<string | undefined> {
   return fs.promises.stat(folder, { bigint: true }).then(
      (stat) => `${stat.dev}:${stat.ino}`,
      () => undefined,
   );
}

/** A version folder whose `committing` marker no row settles. */
interface CommittingPlacement {
   environment: string;
   package: string;
   dirName: string;
}

/**
 * Every version folder under `<root>/publisher_data/` with a `committing`
 * marker and no row in `storedVersions` (by environment, then package): a
 * placement that may have committed. Only ambiguous when the rows are not
 * authoritative ({@link rowsAreAuthoritative}); the boot's recovery check
 * refuses it then (`recovery_unsettled`).
 */
export async function findCommittingPlacements(
   root: string,
   storedVersions: ReadonlyMap<
      string,
      ReadonlyMap<string, ReadonlySet<string>>
   >,
): Promise<CommittingPlacement[]> {
   const data = path.join(root, PUBLISHER_DATA_DIR);
   const found: CommittingPlacement[] = [];
   for (const environment of await directories(data)) {
      const environmentDir = path.join(data, environment);
      if (await exists(path.join(environmentDir, BUILTIN_MARKER))) continue;
      for (const [packageName, phases] of await readPendingPlacements(
         environmentDir,
      )) {
         const owned = storedVersions.get(environment)?.get(packageName);
         for (const [dirName, phase] of phases) {
            if (phase !== "committing" || owned?.has(dirName)) continue;
            const manifest = path.join(
               environmentDir,
               packageName,
               dirName,
               PACKAGE_MANIFEST_NAME,
            );
            if (await exists(manifest)) {
               found.push({ environment, package: packageName, dirName });
            }
         }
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
   previousClose: PreviousCloseState,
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

/** How many folders the refusal names before it says how many more there are. */
const NAMED_FOLDERS = 10;

/**
 * Startup refused: publisher.db lost rows its package folders still name.
 * The message names the folders and every way out: put the log back, move
 * the folders aside and publish again, or discard them with
 * `--initialize-storage`.
 */
export class StoreRowsMissingError extends Error {
   readonly code = STORE_ROWS_MISSING_CODE;
   /** `<environment>/<package>` for each folder, the evidence. */
   readonly packages: string[];
   constructor(
      readonly folders: readonly RowlessPackageFolder[],
      readonly previousClose: "none" | "no_wal" | "unclean" | null,
   ) {
      const packages = folders.map((f) => `${f.environment}/${f.package}`);
      const named = packages
         .slice(0, NAMED_FOLDERS)
         .map((p) => `${PUBLISHER_DATA_DIR}/${p}`)
         .join(", ");
      const more =
         packages.length > NAMED_FOLDERS
            ? ` and ${packages.length - NAMED_FOLDERS} more`
            : "";
      const gone = folders
         .filter((f) => f.environmentMissing)
         .map((f) => f.environment);
      const environments =
         gone.length > 0
            ? ` (and environment${new Set(gone).size > 1 ? "s" : ""} ${[...new Set(gone)].map((e) => `'${e}'`).join(", ")})`
            : "";
      super(
         `publisher.db has no rows for ${packages.length} package folder${packages.length === 1 ? "" : "s"}` +
            `${environments} under ${PUBLISHER_DATA_DIR}/: ${named}${more}. ` +
            `The store lost commits its write-ahead log held (publisher.db.wal missing or torn, ` +
            `as a copy or restore that took publisher.db alone after a crash leaves it), ` +
            `so startup is refused rather than serving an emptied store. Those folders ` +
            `were kept. To recover, either restore publisher.db ` +
            `together with its publisher.db.wal from the same backup and start again; or move ` +
            `those folders out of ${PUBLISHER_DATA_DIR}/, start again, create each missing ` +
            `environment, and publish each package again from the moved copy; or, to discard ` +
            `them, start once with --initialize-storage, which wipes the store and every ` +
            `package copy under ${PUBLISHER_DATA_DIR}/ and boots from publisher.config.json. ` +
            `See docs/local-state.md. [${STORE_ROWS_MISSING_CODE}]`,
      );
      this.name = "StoreRowsMissingError";
      this.packages = packages;
   }
}

/** The stable code of the refusal for leftovers a boot cannot settle safely. */
const RECOVERY_UNSETTLED_CODE = "recovery_unsettled";

/**
 * Something an interrupted write left aside that the boot cannot settle
 * without risking committed data: where it is, why, and what to do.
 */
/** What kind of leftover an {@link UnsettledLeftover} is. */
type LeftoverKind =
   | "committing marker"
   | "package delete intent"
   | "create record"
   | "environment delete folder";

export interface UnsettledLeftover {
   /** Relative to the server root. */
   path: string;
   kind: LeftoverKind;
   reason: string;
   /** The exact steps that settle it (docs/local-state.md lists the same). */
   recovery: string;
}

/**
 * Startup refused: an interrupted write left something aside that the boot
 * cannot prove uncommitted, nor put back (#2345). Recovery destroys only what
 * is provably uncommitted; on any ambiguity it keeps every byte and refuses,
 * before settling anything, naming each path and how to recover.
 */
export class RecoveryUnsettledError extends Error {
   readonly code = RECOVERY_UNSETTLED_CODE;
   constructor(readonly leftovers: readonly UnsettledLeftover[]) {
      super(
         `Startup refused: ${leftovers.length} leftover${leftovers.length === 1 ? "" : "s"} of an interrupted write cannot be settled without risking committed data, so nothing was settled and every file was kept. ` +
            leftovers
               .map(
                  (l) =>
                     `${l.path} (${l.kind}): ${l.reason}. To settle it: ${l.recovery}`,
               )
               .join(" ") +
            ` See docs/local-state.md. [${RECOVERY_UNSETTLED_CODE}]`,
      );
      this.name = "RecoveryUnsettledError";
   }
}

/**
 * The refusal for `found`, or undefined when it is not the trace of a store
 * that lost rows ({@link looksReset}).
 */
export function storeRowsMissingRefusal(
   found: readonly RowlessPackageFolder[],
   previousClose: "none" | "no_wal" | "unclean" | null,
): StoreRowsMissingError | undefined {
   if (!looksReset(found, previousClose)) return undefined;
   return new StoreRowsMissingError(lostRowFolders(found), previousClose);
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
 * tree with its own publisher.json), or undefined when it is not one. A
 * folder in `pending` (a placement that provably did not commit) is not
 * counted.
 */
async function packageShape(
   dir: string,
   pending: ReadonlySet<string> = new Set(),
): Promise<number | undefined> {
   if (await exists(path.join(dir, PACKAGE_MANIFEST_NAME))) return 0;
   let versions = 0;
   for (const name of await directories(dir)) {
      if (pending.has(name)) continue;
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
