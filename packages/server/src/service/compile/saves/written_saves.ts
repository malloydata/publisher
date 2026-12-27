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
import { GivenSchemas } from "./given_schemas";
import type { SavesJob } from "./make_saves";
import { ModelKeys } from "./model_keys";
import { PackageFiles } from "./package_files";
import type { SavedFailure, SavedModel } from "./saved_model";
import { SaveStore } from "./save_store";

/** Plain data. What the files' saves were made from, and what to write from them. */
export interface WrittenJob
   extends Omit<SavesJob, "paths" | "trial" | "storedTables"> {
   written: WrittenModel[];
}

/** `unsaved`: it was not made, and a later try may make it. */
export type WrittenSave = { key: string } & (
   | { state: "saved" }
   | { state: "unsaved"; reason: string }
);

export async function makeWrittenSaves(
   job: WrittenJob,
): Promise<WrittenSave[]> {
   const maker = new WrittenMaker(job);
   const made: WrittenSave[] = [];
   for (const written of job.written) {
      const { key } = written;
      try {
         await maker.make(written);
         made.push({ key, state: "saved" });
      } catch (error) {
         made.push({ key, state: "unsaved", reason: errMessage(error) });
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

   constructor({
      folder,
      directory,
      inputs,
      connections,
      queriesLimited,
      extracts,
   }: WrittenJob) {
      this.folder = folder;
      this.store = new SaveStore(directory);
      this.files = new PackageFiles(folder, extracts);
      this.given = new GivenSchemas(inputs, connections);
      this.keys = new ModelKeys({
         ...this.files,
         inputs: this.given.inputs,
         dialects: this.given.dialects,
         connections: connections.map(({ name }) => name),
         queriesLimited,
         compilerOutput: COMPILER_OUTPUT,
      });
   }

   async make(written: WrittenModel): Promise<void> {
      const { key, modelPath, baseKey } = written;
      if (await this.store.has(key)) return;
      const paths = await this.keys.reachedBy(modelPath);
      if ((await this.keys.ofFile(modelPath)) !== baseKey) {
         throw new Error(`${modelPath} is not the file its save was made of.`);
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
      const save = await this.given.over(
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
