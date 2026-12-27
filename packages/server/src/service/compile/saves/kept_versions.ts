// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The saves of every version that a start finds in the store: what is there stays,
 * what is missing is made, and what no version lists is deleted. Nothing is read of
 * a save that is there. A start does this before the server is ready.
 */

import { isOutOfSpace, PackageLoadTimeoutError } from "../../../errors";
import { logger } from "../../../logger";
import { runBounded } from "../../materialization/domain/bounded_pool";
import { SaveStore } from "./save_store";
import { type VersionFile, VersionFiles } from "./version_file";
import type { VersionMaker, VersionToMake } from "./version_maker";

/** A version with a row in the store. */
export interface KeptVersion {
   environmentName: string;
   packageName: string;
   versionId: string;
   /** Of its file, from its row. Absent: the row has no inputs hash, so it is made. */
   key?: string;
   /** Reads what its making needs. Called once it is its turn, and not when it has a file. */
   toMake(): Promise<Omit<VersionToMake, "background">>;
}

/** What a start found or made of a version. */
type KeptOutcome =
   /** `inputsHash`: of one that was made, for its row. */
   | { key: string; inputsHash?: string }
   /** It has no file until a start or a reload makes it. `reason` is for callers. */
   | { key: undefined; reason: string };

interface Listed {
   /** Whether the version file stays, and the saves that it lists. */
   version(key: string, version: VersionFile): boolean;
   /** The saves that something else lists: a binding, or a record in memory. */
   saves: ReadonlySet<string>;
}

/**
 * Makes what the versions lack, those of as many packages side by side as `workers`
 * says. On a full disk it stops, deletes what `listed` does not name, and goes on
 * once; when the disk is full again the versions left have no file, and `diskFull`
 * says so. Never rejects for one version.
 */
export async function makeKeptVersions(
   versions: readonly KeptVersion[],
   {
      directory,
      maker,
      workers,
      listed,
   }: {
      directory: string;
      maker: Pick<VersionMaker, "make">;
      workers: number;
      listed: Listed;
   },
): Promise<{ outcomes: Map<KeptVersion, KeptOutcome>; diskFull: boolean }> {
   const files = new VersionFiles(directory);
   const outcomes = new Map<KeptVersion, KeptOutcome>();
   const lacking = new Map<string, KeptVersion[]>();
   for (const version of versions) {
      if (version.key !== undefined && (await isWhole(files, version.key))) {
         outcomes.set(version, { key: version.key });
         continue;
      }
      const name = JSON.stringify([
         version.environmentName,
         version.packageName,
      ]);
      lacking.set(name, [...(lacking.get(name) ?? []), version]);
   }

   let diskFull = false;
   const makeAll = async (kept: KeptVersion[]) => {
      for (const version of kept) {
         if (diskFull) return;
         if (outcomes.has(version)) continue;
         const outcome = await makeOne(version, maker);
         if (outcome === "disk full") diskFull = true;
         else outcomes.set(version, outcome);
      }
   };
   const tasks = [...lacking.values()].map((kept) => () => makeAll(kept));
   await runBounded(tasks, workers);
   if (diskFull) {
      // No job runs now, so no save is there that its version does not list yet.
      logger.warn("The disk is full: deleting compiled models nothing lists");
      const there = new Set([...outcomes.values()].map(({ key }) => key));
      await deleteUnlisted(directory, {
         saves: listed.saves,
         // The caller cannot know the key of a version that was made just now.
         version: (key, file) => there.has(key) || listed.version(key, file),
      }).catch((error: unknown) =>
         logger.error("Could not delete compiled models", { error }),
      );
      diskFull = false;
      await runBounded(tasks, workers);
   }
   for (const version of versions) {
      if (!outcomes.has(version)) {
         outcomes.set(version, { key: undefined, reason: DISK_FULL });
      }
   }
   return { outcomes, diskFull };
}

const DISK_FULL =
   "The server's disk is full, so its models were not compiled. Free space, or raise the quota, then reload the package or restart the server.";

async function isWhole(files: VersionFiles, key: string): Promise<boolean> {
   try {
      const read = await files.get(key);
      return read.found && read.gone.length === 0;
   } catch (error) {
      // The disk does not say. Making it finds the saves that can be read.
      logger.warn("Could not look for a version's compiled models", { error });
      return false;
   }
}

async function makeOne(
   kept: KeptVersion,
   maker: Pick<VersionMaker, "make">,
): Promise<KeptOutcome | "disk full"> {
   const { environmentName, packageName, versionId } = kept;
   let why: unknown;
   try {
      const made = await maker.make({
         ...(await kept.toMake()),
         background: true,
      });
      if (made.key !== undefined) {
         return { key: made.key, inputsHash: made.inputsHash };
      }
      why = made.why;
   } catch (error) {
      why = error;
   }
   if (isOutOfSpace(why)) return "disk full";
   logger.error("A version's models were not compiled", {
      environmentName,
      packageName,
      versionId,
      error: why,
   });
   return {
      key: undefined,
      reason:
         why instanceof PackageLoadTimeoutError
            ? why.message
            : "Its compiled models could not be made or saved. The server's log says why.",
   };
}

/**
 * Deletes the version files that `listed` does not name, then every save that
 * neither a version file left nor `listed` names. Only while nothing makes a save:
 * one that is written is listed later. Throws before it deletes a save when a version
 * file that stays cannot be read.
 */
export async function deleteUnlisted(
   directory: string,
   listed: Listed,
): Promise<void> {
   const { store: versionFiles } = new VersionFiles(directory);
   const saves = new SaveStore(directory);
   const kept = new Set(listed.saves);
   let deleted = 0;
   for (const key of (await versionFiles.list()).keys()) {
      const read = await versionFiles.get(key);
      if (!read.found && read.reason === "unreadable") throw read.error;
      if (read.found && listed.version(key, read.value as VersionFile)) {
         for (const file of (read.value as VersionFile).files) {
            kept.add(file.key);
         }
         continue;
      }
      await versionFiles.delete(key);
      deleted++;
   }
   for (const key of (await saves.list()).keys()) {
      if (kept.has(key)) continue;
      await saves.delete(key);
      deleted++;
   }
   for (const store of [versionFiles, saves]) await store.deleteUnfinished();
   if (deleted > 0) {
      logger.info("Deleted compiled models that nothing lists", { deleted });
   }
}
