// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The saves of every version that a start finds in the store: what is there stays,
 * what is missing is made, and what no version lists is deleted. Nothing is read of
 * a save that is there. A start does this before the server is ready.
 */

import {
   type ExtractDeclarationFinding,
   isOutOfSpace,
   PackageLoadTimeoutError,
   PackageManifestError,
} from "../../../errors";
import { logger } from "../../../logger";
import { runBounded } from "../../materialization/domain/bounded_pool";
import { PackageLoadWorkerExitedError } from "../../package/load/package_load_pool";
import type { MissingInput } from "./model_keys";
import { SaveStore } from "./save_store";
import { type VersionFile, VersionFiles } from "./version_file";
import type { MadeVersion, VersionMaker, VersionToMake } from "./version_maker";
import { ContractLacksInputError } from "./version_reads";

/** A version with a row in the store. */
export interface KeptVersion {
   environmentName: string;
   packageName: string;
   versionId: string;
   /** Of its file, from its row. Absent: the row has no inputs hash, so it is made. */
   key?: string;
   /** The file that was written of it just now. It is not read again when it is the one of `key`. */
   written?: { key: string; file: VersionFile };
   /**
    * Reads what its making needs. Called once it is its turn, and not when it has a
    * file. Throws a {@link NotMadeError} where it can name the cause. `file`: its own,
    * for a job that is to make the keys in it again.
    */
   toMake(file?: KeptFile): Promise<Omit<VersionToMake, "background">>;
}

/** A version's file, for a job that is to make the keys in it again. */
export interface KeptFile {
   key: string;
   version: VersionFile;
}

/** Why a version is not loaded, in words for a caller. */
interface NotLoaded {
   reason: string;
   /** What it needs is away for now: it is tried again without a restart. */
   triesAgain?: true;
   /** No load may serve its models. */
   isRefused?: true;
   /**
    * Where its extracts are refused. `forQueries` is what a query of it hears in
    * place of `reason`, which names what only the package's author and the
    * operator may know.
    */
   extracts?: {
      forQueries: string;
      findings: readonly ExtractDeclarationFinding[];
   };
}

/** What {@link KeptVersion.toMake} throws for a cause that a caller may read. */
export class NotMadeError extends Error implements NotLoaded {
   readonly triesAgain?: true;
   readonly isRefused?: true;
   readonly extracts?: NotLoaded["extracts"];
   constructor(
      readonly reason: string,
      {
         cause,
         triesAgain,
         isRefused,
         extracts,
      }: Omit<NotLoaded, "reason"> & { cause: unknown },
   ) {
      super(reason, { cause });
      this.triesAgain = triesAgain;
      this.isRefused = isRefused;
      this.extracts = extracts;
   }
}

/** What a start found or made of a version. */
type KeptOutcome =
   | {
        key: string;
        file: VersionFile;
        /** Of one that was made: for its row, and the tables whose types its plan asks for and has not. */
        made?: ReturnType<typeof madeOf>;
     }
   | NotKept;

export type NotKept =
   /** It has no file until a start or a reload makes it. */
   | ({ key: undefined } & NotLoaded)
   /** Its contract lacks these: it has none until they are read. */
   | { key: undefined; lacks: readonly MissingInput[] };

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
      settled = () => {},
   }: {
      directory: string;
      maker: Pick<VersionMaker, "make">;
      workers: number;
      /** Undefined when it is not known: then nothing is deleted. */
      listed: Listed | undefined;
      /** Called once for each version when its outcome is known. */
      settled?: (version: KeptVersion, outcome: KeptOutcome) => void;
   },
): Promise<{ outcomes: Map<KeptVersion, KeptOutcome>; diskFull: boolean }> {
   const files = new VersionFiles(directory);
   const outcomes = new Map<KeptVersion, KeptOutcome>();
   const settle = (version: KeptVersion, outcome: KeptOutcome) => {
      outcomes.set(version, outcome);
      settled(version, outcome);
   };
   const lacking = new Map<string, KeptVersion[]>();
   /** Of those that lack a save: what their files record. */
   const recorded = new Map<KeptVersion, KeptFile>();
   for (const version of versions) {
      const { key } = version;
      const found = key && (await fileAt(files, key, version.written));
      if (key && found && found.gone.length === 0) {
         settle(version, { key, file: found.version });
         continue;
      }
      if (found) {
         recorded.set(version, { key: version.key!, version: found.version });
      }
      // Of any environment: packages of one name are often the same files.
      const { packageName } = version;
      lacking.set(packageName, [...(lacking.get(packageName) ?? []), version]);
   }

   let diskFull = false;
   const makeAll = async (kept: KeptVersion[]) => {
      for (const version of kept) {
         if (diskFull) return;
         if (outcomes.has(version)) continue;
         const outcome = await makeOne(version, maker, recorded.get(version));
         if (outcome === "disk full") diskFull = true;
         else settle(version, outcome);
      }
   };
   const tasks = [...lacking.values()].map((kept) => () => makeAll(kept));
   await runBounded(tasks, workers);
   if (diskFull && listed) {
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
         settle(version, { key: undefined, reason: DISK_FULL });
      }
   }
   return { outcomes, diskFull };
}

const DISK_FULL =
   "The server's disk is full, so its models were not compiled. Free space, or raise the quota, then reload the package or restart the server.";

/** The file of `key`, and which of its saves are gone. */
async function fileAt(
   files: VersionFiles,
   key: string,
   written: KeptVersion["written"],
) {
   try {
      const read = await files.get(
         key,
         written?.key === key ? written.file : undefined,
      );
      return read.found ? read : undefined;
   } catch (error) {
      // The disk does not say. Making it finds the saves that can be read.
      logger.warn("Could not look for a version's compiled models", { error });
      return undefined;
   }
}

/**
 * What `make` makes of a version whose saves are lost, given what `file`, its own,
 * records. Where that gives another key than the file has, the record is of
 * other inputs than the version has now, and where it gives none, the record may be
 * at fault: it is then made as one that has no file.
 */
export async function madeAgain<Made extends { key?: string; why?: unknown }>(
   file: KeptFile | undefined,
   make: (file?: KeptFile) => Promise<Made>,
): Promise<Made> {
   const made = await make(file);
   const isOfRecords = file?.version.refusedSql || file?.version.hasExtracts;
   if (!isOfRecords || made.key === file.key) return made;
   return made.key === undefined && isOfNoRecord(made.why) ? made : make();
}

/** Whether `why` a version was not made lies elsewhere than in what its file records. */
const isOfNoRecord = (why: unknown): boolean =>
   why instanceof NotMadeError ||
   why instanceof PackageManifestError ||
   why instanceof PackageLoadWorkerExitedError ||
   why instanceof PackageLoadTimeoutError ||
   isOutOfSpace(why);

/** What the row of a version is told of one that was made. */
export const madeOf = ({
   inputsHash,
   saves,
}: Extract<MadeVersion, { key: string }>) => ({
   inputsHash,
   untyped: saves.askedTables.filter((table) => table.untyped),
});

async function makeOne(
   kept: KeptVersion,
   maker: Pick<VersionMaker, "make">,
   file: KeptFile | undefined,
): Promise<KeptOutcome | "disk full"> {
   const { environmentName, packageName, versionId } = kept;
   const which = { environmentName, packageName, versionId };
   const makeWith = async (recorded?: KeptFile) => {
      // The worker hands an error back without its class.
      let unread: unknown;
      try {
         const { read, ...version } = await kept.toMake(recorded);
         const made = await maker.make({
            ...version,
            ...(read && {
               read: async (missing) => {
                  try {
                     return await read(missing);
                  } catch (error) {
                     unread = error;
                     throw error;
                  }
               },
            }),
            background: true,
         });
         return made.key !== undefined
            ? made
            : { key: undefined, why: unread ?? made.why };
      } catch (error) {
         return { key: undefined, why: error };
      }
   };
   const make = () => madeAgain(file, makeWith);
   let made = await make();
   if (
      made.key === undefined &&
      made.why instanceof PackageLoadWorkerExitedError
   ) {
      logger.warn("A worker exited while it compiled a version: trying again", {
         ...which,
         error: made.why,
      });
      made = await make();
   }
   if (made.key !== undefined) {
      return { key: made.key, file: made.file, made: madeOf(made) };
   }
   const { why } = made;
   if (isOutOfSpace(why)) return "disk full";
   if (why instanceof ContractLacksInputError) {
      logger.info("A version's contract lacks an input that it reads", {
         ...which,
         missing: why.missing,
      });
      return { key: undefined, lacks: why.missing };
   }
   logger.error("A version's models were not compiled", {
      ...which,
      error: why,
   });
   if (why instanceof NotMadeError) {
      const { reason, triesAgain, isRefused, extracts } = why;
      return {
         key: undefined,
         reason,
         ...(triesAgain && { triesAgain }),
         ...(isRefused && { isRefused }),
         ...(extracts && { extracts }),
      };
   }
   // Trying again does not cure what publisher.json says; a file's error may pass.
   if (why instanceof PackageManifestError && why.about === "text") {
      return { key: undefined, reason: why.message, isRefused: true };
   }
   return {
      key: undefined,
      reason:
         why instanceof PackageLoadTimeoutError
            ? why.message
            : why instanceof PackageLoadWorkerExitedError
              ? "The worker that compiled its models exited, twice. The server may be short of memory; its log says more."
              : "Its models could not be compiled or saved. The server's log says why.",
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
