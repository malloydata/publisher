// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A version that the server holds, as `service/package/` reads it. */

import { ServiceUnavailableError } from "../../../errors";
import { logger } from "../../../logger";
import { Model } from "../../package/model";
import type {
   BindingToServe,
   VersionToServe,
} from "../../package/version_to_serve";
import type { VersionListing } from "../../package/version_listing";
import type { MissingInput } from "./model_keys";
import type { Make } from "./make_once";
import type { ModelsInMemory, SavedFile } from "./models_in_memory";
import type { VersionRecord } from "./version_record";
import { compiledFileOf } from "./version_to_list";

type Served = VersionRecord["current"];

/** Why a file that reads `inputs` is refused, for a caller to read, where more is known than that. */
export type WhyRefused = (
   inputs: readonly MissingInput[],
   path: string,
) => Error | undefined;

/**
 * `record` as a package serves it, over the models that `models` keeps in memory. `make` makes a
 * save that is gone. `record` must have been compiled, and its version file holds a
 * listing. Ask again after a later compile; a bind needs no new one.
 */
export function toServe(
   record: VersionRecord,
   models: ModelsInMemory,
   make: (path: string) => Make,
   whyRefused: WhyRefused = () => undefined,
): VersionToServe {
   const { compiled } = record.current;
   const listing = compiled?.version.listing;
   if (!compiled || !listing) {
      throw new Error("A version is served once it is compiled and listed.");
   }
   const bindings = new WeakMap<Served, BindingToServe>();
   const bindingOf = (served: Served) => {
      let binding = bindings.get(served);
      if (!binding) {
         binding = bindingOver(served, models, make);
         bindings.set(served, binding);
      }
      return binding;
   };
   return {
      listing: listing as VersionListing,
      paths: compiled.version.files.map(({ path }) => path),
      surfaceFiles: () => record.current.surfaceFiles(),
      errorOf: (path) =>
         errorOf(record.current, path, { make: make(path), whyRefused }),
      authorSql: (path) =>
         compiled.version.files.flatMap((file) =>
            file.state === "saved" && (path ?? file.path) === file.path
               ? file.authorSql
               : [],
         ),
      stored: compiled.version.storedTables,
      liveCheck: compiled.version.liveCheck,
      get binding() {
         return bindingOf(record.current);
      },
      forgetPassedKeys: (addresses) => record.forgetPassedKeys(addresses),
      isCompiledOnKeysOf: (addresses) => record.isCompiledOnKeysOf(addresses),
   };
}

function bindingOver(
   served: Served,
   models: ModelsInMemory,
   make: (path: string) => Make,
): BindingToServe {
   const { bound, strings } = served.binding;
   const fileOf = (path: string): SavedFile => {
      const file = served.file(path, make(path));
      if (file?.state !== "saved") {
         throw new Error(`There is no model of ${path} to read.`);
      }
      return file.file;
   };
   return {
      servedRevision: served.servedRevision!,
      ...(bound && { bound }),
      ...(strings && { strings }),
      copies: served.copyReports(),
      // Only a bind makes these. Without one the query is answered live.
      written: served.writtenSaves(readFrom(models)),
      use: (paths, run) => {
         const files = paths.map(fileOf);
         return models.use(files, (entries) =>
            run(
               entries.map((entry, i) => ({
                  compiled: compiledFileOf(paths[i], entry.saved),
                  facts: served.factsOf(files[i].key),
                  needsImports: entry.saved.needsImports,
                  shareQueryModel: (materializer) =>
                     entry.model().share(materializer),
               })),
            ),
         );
      },
   };
}

/** Reads a model over the stored tables, which only a bind makes. */
export const readFrom =
   ({ makes }: Pick<ModelsInMemory, "makes">) =>
   async (key: string) =>
      (await makes.read(key, gone)).value as object;

const gone: Make = async ({ reason }) => {
   throw new Error(`A model over the stored tables is ${reason}.`);
};

function errorOf(
   served: Served,
   path: string,
   { make, whyRefused }: { make: Make; whyRefused: WhyRefused },
): Error | undefined {
   const file = served.file(path, make);
   switch (file?.state) {
      case "failed":
         return Model.deserializeCompilationError(
            compiledFileOf(path, { failed: file.failed }).compilationError!,
         );
      case "refused":
         // It names none of them: the log does, and what a publish answers.
         return (
            whyRefused(file.inputs, path) ??
            new ServiceUnavailableError(
               `Model ${path} cannot answer: something that it reads could not be read. It is tried again when the package is queried or reloaded.`,
            )
         );
      case "lost":
         // Its cause can name a path on this server, so only the log says it.
         logger.error("A compiled model is gone and could not be made again", {
            modelPath: path,
            error: file.error,
         });
         return new ServiceUnavailableError(
            `Model ${path} cannot answer: its compiled form is gone and could not be made again. A reload of the package tries anew.`,
         );
      default:
         return undefined;
   }
}
