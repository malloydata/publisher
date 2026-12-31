// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The saved models in memory: one read for all who ask for a key, under the
 * limit of a {@link ModelCache}.
 *
 * Memory is filled from the store alone. A model that has no save is made, saved
 * and then read, so what is served is always what a restart would serve.
 */

import { logger } from "../../../logger";
import type { ModelCache } from "../../model/model_cache";
import {
   LoadedAnewError,
   MadeInVainError,
   MakeOnce,
   type Make,
} from "./make_once";
import { ModelEntry } from "./model_entry";
import type { SavedFailure, SavedModel } from "./saved_model";
import type { SaveStore } from "./save_store";

/** One model file to read. */
export interface SavedFile {
   key: string;
   /** Makes its save when there is none ({@link Make}). */
   make: Make;
   /**
    * Told that making the save gave nothing to read, as each version is that
    * waited for it. Whoever holds the version notes it and asks no more: each
    * query would compile the model again.
    */
   lost(error: Error): void;
}

/**
 * A model could not be made, or not be read. Everyone who waits for its key gets
 * this, and they may be of other packages, so it says nothing of the package that
 * began the read or of the server's files. The log has the reason.
 */
class NoModelError extends Error {
   constructor(
      /** No save can be made. Otherwise a read failed, and may succeed next time. */
      readonly lost: boolean,
   ) {
      super(
         lost
            ? "The compiled model could not be made."
            : "The compiled model could not be read this time.",
      );
   }
}

export class ModelsInMemory {
   /** The makes of the whole server, which whoever makes saves ahead of a query also goes through. */
   readonly makes: MakeOnce;

   constructor(
      store: Pick<SaveStore, "has" | "get">,
      private readonly cache: ModelCache,
   ) {
      this.makes = new MakeOnce(oneReadAtATime(store));
   }

   /**
    * What `run` answers over the models of `files`, in their order. All of them
    * are in memory until it settles. `run` must not hand a model out, nor write
    * to one: it may leave memory afterwards, and other versions use the same.
    */
   use<R>(
      files: readonly SavedFile[],
      run: (models: ModelEntry[]) => R | Promise<R>,
      signal?: AbortSignal,
   ): Promise<R> {
      return this.cache.use(
         files.map((file) => ({
            key: file.key,
            read: (grew) => this.read(file, grew),
            failed: (error) => {
               if (error instanceof NoModelError && error.lost)
                  file.lost(error);
            },
         })),
         run,
         signal,
      );
   }

   private async read(
      file: SavedFile,
      grew: (bytes: number) => void,
   ): Promise<{ value: ModelEntry; bytes: number }> {
      try {
         const { value, rawBytes } = await this.makes.read(file.key, file.make);
         const saved = value as SavedModel | SavedFailure;
         if ("failed" in saved) {
            // The version's file says so of such a text, and nobody asks for it.
            throw new MadeInVainError(
               `The save of ${file.key} holds no model: ${saved.failed.message}`,
            );
         }
         const entry = new ModelEntry(saved, rawBytes, grew);
         return { value: entry, bytes: entry.bytes };
      } catch (error) {
         const { cause } = error as Error;
         if (cause instanceof LoadedAnewError) throw cause;
         // Any other error is of a read, which may succeed for the next caller.
         const lost = error instanceof MadeInVainError;
         logger.error(
            lost
               ? "A compiled model could not be made"
               : "A compiled model could not be read",
            { key: file.key, error },
         );
         throw new NoModelError(lost);
      }
   }
}

/**
 * `store`, reading one save at a time. A read works on the main thread and
 * gives a turn of the event loop after each step. The steps of two reads would
 * run in the same turn, and hold up everyone else for twice as long.
 */
function oneReadAtATime(
   store: Pick<SaveStore, "has" | "get">,
): Pick<SaveStore, "has" | "get"> {
   let last: Promise<unknown> = Promise.resolve();
   return {
      has: (key) => store.has(key),
      get: (key) => {
         const read = last.then(() => store.get(key));
         last = read.catch(() => {});
         return read;
      },
   };
}
