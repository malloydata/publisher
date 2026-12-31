// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One compile for each key. Whoever needs a save that is not there asks here;
 * the first one makes it, and everyone else who asks meanwhile waits for that.
 *
 * A read that fails is not a save that is missing: the file may be sound, and
 * a disk in trouble would otherwise turn every read into a compile. So the read
 * is tried again, and if it goes on failing the caller gets its error. Nothing
 * is compiled for it, and the next caller starts anew.
 *
 * A compile that fails fails for all who wait, and is not remembered. So the
 * caller records it on the version, and while that record stands no query asks
 * again: on a full disk each query would compile the model anew.
 *
 * It holds only what is being made. One instance serves the whole server, on
 * the thread that hands out the compiles: two instances would not see each other's.
 */

import { setTimeout as sleep } from "timers/promises";
import { ServiceUnavailableError } from "../../../errors";
import type { Unpacked } from "./save_file";
import type { SaveRead, SaveStore } from "./save_store";

/** Why a save has to be made. */
export type Unusable = Exclude<
   SaveRead,
   { found: true } | { reason: "unreadable" }
>;

/**
 * Makes the save of the key it is for, and returns once it is in the store.
 *
 * It works for everyone who waits, so it must not carry the abort signal, the
 * deadline or the identity of the request that came first. And it always
 * settles, by a deadline of its own and when its worker dies: until it does,
 * everyone who needs the key waits.
 */
export type Make = (why: Unusable) => Promise<void>;

/** Making a save failed, or the store holds no sound one all the same. */
export class MadeInVainError extends Error {}

/**
 * What a {@link Make} throws where the version has another key now: it is being loaded
 * under that one, and whoever waits for the old save is to ask again.
 */
export class LoadedAnewError extends ServiceUnavailableError {
   constructor() {
      super("The package is being loaded again. Try again.");
   }
}

/** How long to wait before each new try of a read that failed. */
const READ_AGAIN_AFTER_MS = [50, 500];

export class MakeOnce {
   private readonly making = new Map<string, Promise<void>>();

   constructor(private readonly saves: Pick<SaveStore, "get">) {}

   /** What is saved for `key`, from the store also when it was made just now. */
   async read(key: string, make: Make): Promise<Unpacked> {
      const before = await this.usable(key);
      if (before.found) return before;
      await this.once(key, make);
      const after = await this.usable(key);
      if (after.found) return after;
      throw new MadeInVainError(
         `The save of ${key} was made, and is ${after.reason}.`,
         { cause: after.reason === "damaged" ? after.error : undefined },
      );
   }

   private once(key: string, make: Make): Promise<void> {
      let made = this.making.get(key);
      if (!made) {
         made = this.unlessThere(key, make).finally(() =>
            this.making.delete(key),
         );
         this.making.set(key, made);
      }
      return made;
   }

   /** Looks again first: the save may have been made since the caller looked. */
   private async unlessThere(key: string, make: Make): Promise<void> {
      const now = await this.usable(key);
      if (now.found) return;
      try {
         await make(now);
      } catch (cause) {
         throw new MadeInVainError(`The save of ${key} could not be made.`, {
            cause,
         });
      }
   }

   private usable(
      key: string,
   ): Promise<Exclude<SaveRead, { reason: "unreadable" }>> {
      return steadily(async () => {
         const read = await this.saves.get(key);
         if (!read.found && read.reason === "unreadable") throw read.error;
         return read;
      });
   }
}

/** `read`, tried again a little later while it fails. */
async function steadily<T>(read: () => Promise<T>): Promise<T> {
   for (const wait of READ_AGAIN_AFTER_MS) {
      try {
         return await read();
      } catch {
         // The last try, below, is the one whose error counts.
         await sleep(wait);
      }
   }
   return read();
}
