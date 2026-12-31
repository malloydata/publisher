// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Makes the saves of the models that a version answers from its stored tables with
 * (`materialization/written_models.ts`). It reads the saves of the files they are
 * written from and no database, so it runs once those are made.
 */

import type { ModelDef } from "@malloydata/malloy";
import { errMessage } from "../../../utils";
import { COMPILER_OUTPUT } from "../../address/compiler_output";
import {
   compileWritten,
   type WrittenModel,
} from "../../materialization/written_compile";
import { importReadOrder } from "../../model/import_order";
import {
   GivenSchemas,
   type GivenConnection,
   type GivenInput,
} from "./given_schemas";
import type { SavesJob } from "./make_saves";
import {
   InputsNotWholeError,
   type MissingInput,
   ModelKeys,
   type ParsedTexts,
} from "./model_keys";
import { withExtractTargets } from "./extract_targets";
import { PackageFiles } from "./package_files";
import { isSaved, reportKeyOf } from "./copy_reports";
import type { SavedFailure, SavedModel } from "./saved_model";
import { SaveStore } from "./save_store";

/** Plain data. What the files' saves were made from, and what to write from them. */
export interface WrittenJob
   extends Omit<SavesJob, "paths" | "trial" | "storedTables"> {
   written: WrittenModel[];
}

/**
 * `unsaved`: it was not made. `modelPath`: the file it is written from.
 * `keyMoved`: the file's key is not the one the version's file lists, which
 * the same job gives again, so no later try of it makes the model. Without
 * it, a later try may.
 */
export type WrittenSave = { key: string } & (
   | { state: "saved" }
   | { state: "unsaved"; reason: string; modelPath: string; keyMoved?: true }
);

/**
 * The key of a model file, made now, is not the key its save was made under,
 * which the version's file lists. Something a key holds differs between the job
 * that made the version's saves and this one.
 */
class FileKeyMovedError extends Error {
   constructor(modelPath: string) {
      super(`${modelPath} is not the file its save was made of.`);
   }
}

/**
 * `read` answers what the job's inputs lack of those that the files' saves were made
 * from. Rejects when it does, or when it leaves one out.
 */
export async function makeWrittenSaves(
   job: WrittenJob,
   read: (missing: MissingInput[]) => Promise<{
      inputs: GivenInput[];
      connections: GivenConnection[];
   }>,
): Promise<WrittenSave[]> {
   const parsed: ParsedTexts = new Map();
   const readWithTargets = withExtractTargets(job, read);
   let maker = new WrittenMaker(job, parsed);
   let asked = "";
   for (;;) {
      const missing = await maker.lacks();
      if (missing.length === 0) break;
      const before = asked;
      asked = JSON.stringify(missing);
      if (asked === before) throw new InputsNotWholeError(missing);
      const { inputs, connections } = await readWithTargets(missing);
      const names = new Set(connections.map(({ name }) => name));
      job = {
         ...job,
         inputs: [...job.inputs, ...inputs],
         connections: [
            ...job.connections.filter(({ name }) => !names.has(name)),
            ...connections,
         ],
      };
      maker = new WrittenMaker(job, parsed);
   }
   const made: WrittenSave[] = [];
   for (const written of job.written) {
      const { key, modelPath } = written;
      try {
         await maker.make(written);
         made.push({ key, state: "saved" });
      } catch (error) {
         made.push({
            key,
            state: "unsaved",
            reason: errMessage(error),
            modelPath,
            ...(error instanceof FileKeyMovedError && { keyMoved: true }),
         });
      }
   }
   return made;
}

class WrittenMaker {
   private readonly store: SaveStore;
   private readonly files: PackageFiles;
   private readonly given: GivenSchemas;
   private readonly keys: ModelKeys;
   /** By path. Absent in it: the file has no model. */
   private readonly models = new Map<string, ModelDef | undefined>();
   private readonly folder: string;
   private readonly written: readonly WrittenModel[];

   constructor(
      {
         folder,
         directory,
         inputs,
         connections,
         queriesLimited,
         extracts,
         written,
      }: WrittenJob,
      parsed: ParsedTexts,
   ) {
      this.folder = folder;
      this.written = written;
      this.store = new SaveStore(directory);
      this.files = new PackageFiles(folder, extracts);
      this.given = new GivenSchemas(inputs, connections);
      this.keys = new ModelKeys(
         {
            ...this.files,
            inputs: this.given.inputs,
            dialects: this.given.dialects,
            connections: connections.map(({ name }) => name),
            queriesLimited,
            compilerOutput: COMPILER_OUTPUT,
         },
         parsed,
      );
   }

   /** What the inputs lack of what the files to write from name. */
   async lacks(): Promise<MissingInput[]> {
      const missing = new Map<string, MissingInput>();
      for (const path of new Set(
         this.written.map(({ modelPath }) => modelPath),
      )) {
         try {
            await this.keys.ofFile(path);
         } catch (error) {
            // Another error is told of when the model is written.
            if (!(error instanceof InputsNotWholeError)) continue;
            for (const input of error.missing) {
               missing.set(JSON.stringify(input), input);
            }
         }
      }
      return [...missing.values()];
   }

   async make(written: WrittenModel): Promise<void> {
      const { key, modelPath, baseKey } = written;
      if (await isSaved(this.store, written)) return;
      const paths = await this.keys.reachedBy(modelPath);
      if ((await this.keys.ofFile(modelPath)) !== baseKey) {
         throw new FileKeyMovedError(modelPath);
      }
      for (const path of paths) await this.readModel(path);
      const model = this.models.get(modelPath);
      if (!model) throw new Error(`${modelPath} has no model to write from.`);
      const texts = new Map<string, string>();
      for (const url of [
         ...paths.map((path) => this.files.urlOf(path).href),
         // An import can spell a file's URL in another way.
         ...importReadOrder(model.dependencies),
      ]) {
         const text = await this.files.textAtURL(url);
         if (text !== undefined) texts.set(url, text);
      }
      const { save, report } = await this.given.over(
         (connections) =>
            compileWritten(written, {
               folder: this.folder,
               model,
               modelAt: (url) =>
                  this.models.get(this.files.pathOf(new URL(url)) ?? ""),
               models: paths.flatMap((path) => this.models.get(path) ?? []),
               texts,
               connections,
            }),
         await this.keys.dialectsHeldBy(modelPath),
      );
      const reportKey = reportKeyOf(written);
      if (reportKey) await this.store.put(reportKey, report);
      await this.store.put(key, save);
   }

   private async readModel(path: string): Promise<void> {
      if (this.models.has(path)) return;
      const key = await this.keys.ofFile(path);
      const read = key === undefined ? undefined : await this.store.get(key);
      const save = read?.found
         ? (read.value as SavedModel | SavedFailure)
         : undefined;
      this.models.set(path, save && "model" in save ? save.model : undefined);
   }
}
