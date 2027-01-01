// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Makes the saves of versions and the file of each, several at once: as many as
 * the load workers' pool runs, `packageLoad.workers` before the server is ready
 * and at most `packageLoad.jobsAfterReady` of them from then on. A start asks for
 * what its disk lacks, and a publish for its own version. One instance serves the whole server.
 *
 * A start asks for its versions in the `background`. Those of one package are made
 * one after the other: they share most of their files, so the later one finds the
 * saves of the earlier one, and no two workers compile the same text. More
 * workers do not help a package with many versions. A version that somebody waits
 * for has no such turn, and waits for a worker only. At worst a text is
 * compiled twice: before the server is ready, or after it by jobs that run at once.
 */

import type {
   MakeSavesJob,
   PackageLoadPool,
} from "../../package/load/package_load_pool";
import type { SavesJob } from "./make_saves";
import type { MissingInput } from "./model_keys";
import { SaveStore } from "./save_store";
import { type VersionFile, VersionFiles } from "./version_file";
import {
   type BuildModels,
   reportPlanMade,
   type WrittenModel,
} from "../../materialization";
import type { VersionContract } from "../../inputs/contract";
import { isSaved } from "./copy_reports";
import type { Read, ReadInputs } from "./given_schemas";
import type { WrittenJob, WrittenSave } from "./written_saves";
import {
   savesAnswerOf,
   writeVersionFile,
   writtenAnswerOf,
   type WholeSaves,
} from "./whole_saves";

/** A version to make: its job, and what its file says beside the saves. */
export interface VersionToMake
   extends Pick<VersionFile, "contentHash">,
      Pick<MakeSavesJob, "packageName" | "background" | "signal"> {
   environmentName: string;
   job: SavesJob;
   /** What `job` is given its inputs from. */
   contract?: VersionContract;
   /** Reads the inputs that the job lacks. Absent: they are refused. */
   read?: Read<ReadInputs>;
   /** Works out `VersionFile.listing` from its saves. One that throws fails this version alone. */
   list?(
      saves: WholeSaves,
      at: Pick<MakeSavesJob, "background" | "signal">,
   ): Promise<object>;
}

/** What came of a version. */
export type MadeVersion =
   /** `key`: of its file. `inputsHash`: for its row, where a start finds it again. */
   | {
        key: string;
        inputsHash: string;
        file: VersionFile;
        saves: WholeSaves;
     }
   /**
    * It has no file, so the next start makes it again, from the saves that are
    * there. `why` has the system's `code` when the disk refused, and names the
    * setting when the job took too long. It is the signal's reason when that
    * aborted. It can name a path of the server, so it is for the log, never for
    * a caller. `saves`: what was made all the same.
    */
   | { key: undefined; why: Error; saves?: WholeSaves };

export class VersionMaker {
   /** The last background version of each package, until it is made. */
   private readonly last = new Map<string, Promise<MadeVersion>>();

   constructor(private readonly pool: Pick<PackageLoadPool, "makeSaves">) {}

   /** Never rejects, so whoever asks for many hears of each. */
   make(version: VersionToMake): Promise<MadeVersion> {
      if (!version.background) return this.makeNow(version);
      const { environmentName, packageName } = version;
      const name = JSON.stringify([environmentName, packageName]);
      const before = this.last.get(name);
      const made = (async () => {
         await before;
         return await this.makeNow(version);
      })();
      this.last.set(name, made);
      void made.then(() => {
         if (this.last.get(name) === made) this.last.delete(name);
      });
      return made;
   }

   /**
    * Makes, in one job, those of `written` that have no save, once the version has
    * its own. Answers what could not be made. `rest` is asked only when one is
    * missing.
    */
   async write(
      {
         packageName,
         directory,
         background,
         signal,
      }: Pick<VersionToMake, "packageName" | "background" | "signal"> &
         Pick<WrittenJob, "directory">,
      written: readonly WrittenModel[],
      rest: () => Promise<
         Omit<WrittenJob, "directory" | "written"> & Pick<VersionToMake, "read">
      >,
   ): Promise<Extract<WrittenSave, { state: "unsaved" }>[]> {
      const store = new SaveStore(directory);
      const missing: WrittenModel[] = [];
      for (const one of written) {
         if (!(await isSaved(store, one))) missing.push(one);
      }
      if (missing.length === 0) return [];
      const { read = readsNothing, ...given } = await rest();
      const job: WrittenJob = { ...given, directory, written: missing };
      const made = writtenAnswerOf(
         await this.pool.makeSaves({
            packageName,
            packagePath: job.folder,
            job,
            read: (lacking) => read(lacking as MissingInput[]),
            background,
            signal,
         }),
      );
      return made.filter((one) => one.state === "unsaved");
   }

   /**
    * What a run of the version builds from, which no file holds. A save that is gone is made again. It goes behind the
    * loads, and rejects where the worker cannot make it.
    */
   async buildModels({
      packageName,
      signal,
      job,
      read = readsNothing,
   }: Pick<
      VersionToMake,
      "packageName" | "signal" | "job" | "read"
   >): Promise<BuildModels> {
      const { buildModels } = savesAnswerOf(
         await this.pool.makeSaves({
            packageName,
            packagePath: job.folder,
            job: {
               ...job,
               plansOnly: true,
               buildModels: true,
            } satisfies SavesJob,
            read: (missing) => read(missing as MissingInput[]),
            background: true,
            signal,
         }),
      );
      if (!buildModels) throw new Error("The job made no build models.");
      return buildModels;
   }

   private async makeNow({
      packageName,
      background,
      signal,
      job,
      read = readsNothing,
      contentHash,
      contract,
      list,
   }: VersionToMake): Promise<MadeVersion> {
      let saves: WholeSaves | undefined;
      try {
         saves = savesAnswerOf(
            await this.pool.makeSaves({
               packageName,
               packagePath: job.folder,
               job,
               read: (missing) => read(missing as MissingInput[]),
               background,
               signal,
            }),
         );
         reportPlanMade(saves, packageName);
         // One with an `unsaved` file is not kept: no version file is written.
         const listing = saves.made.some(({ state }) => state === "unsaved")
            ? undefined
            : await list?.(saves, { background, signal });
         const written = await writeVersionFile(
            new VersionFiles(job.directory),
            {
               ...saves,
               contentHash,
               contract,
               listing,
               job,
            },
         );
         return written === undefined
            ? { key: undefined, why: new Error(whyUnsaved(saves)), saves }
            : { ...written, saves };
      } catch (error) {
         const why = error instanceof Error ? error : new Error(String(error));
         return { key: undefined, why, ...(saves && { saves }) };
      }
   }
}

const readsNothing: Read<ReadInputs> = async () => ({
   inputs: [],
   connections: [],
});

function whyUnsaved({ made }: WholeSaves): string {
   const files = made.flatMap((file) =>
      file.state === "unsaved" ? [`${file.path}: ${file.reason}`] : [],
   );
   return `Some files have no save. ${files.join(" ")}`;
}
