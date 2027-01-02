// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The folder of saves: one file for each key, named by it.
 *
 * Any file here may be deleted at any time: what it held is made again. The
 * store checks that a file was saved for the key asked for, and nothing else
 * about the key. Whoever calls it makes the key (service/address/) and says
 * which saves are in use.
 */

import * as fs from "fs";
import * as path from "path";
import { setTimeout as sleep } from "timers/promises";
import { writeFileDurably } from "../../core/durable_file";
import {
   FIRST_LINE_BYTES,
   looksWhole,
   packSave,
   unpackSaveInTurns,
   type Unpacked,
} from "./save_file";

const KEY = /^[0-9a-f]{64}$/;

/** What `writeFileDurably` names the file it writes before the rename. */
const UNFINISHED = /^\.[0-9a-f]{64}\..+\.tmp$/;

/**
 * How Windows refuses to replace a file someone is reading, and to read one
 * being replaced. Either passes in moments.
 */
const BUSY = new Set(["EPERM", "EACCES", "EBUSY"]);
const BUSY_ATTEMPTS = 5;
const BUSY_WAIT_MS = 20;

export type SaveRead =
   | ({ found: true } & Unpacked)
   | { found: false; reason: "missing" }
   /** It was read, and is not a sound save of the key. `error` says why. */
   | { found: false; reason: "damaged"; error: Error }
   /** The read failed, and the file may be sound. */
   | { found: false; reason: "unreadable"; error: Error };

function errorCode(error: unknown): string | undefined {
   return (error as NodeJS.ErrnoException | undefined)?.code;
}

/** `attempt`, again a few times while another process holds the file. */
async function whileBusy<T>(attempt: () => Promise<T>): Promise<T> {
   for (let tried = 1; ; tried++) {
      try {
         return await attempt();
      } catch (error) {
         const busy = BUSY.has(errorCode(error) ?? "");
         if (!busy || tried === BUSY_ATTEMPTS) throw error;
         await sleep(BUSY_WAIT_MS * tried);
      }
   }
}

export class SaveStore {
   /** `directory` is made by the first {@link put}. */
   constructor(private readonly directory: string) {}

   /**
    * Save `value` under `key`, in place of any file there. A reader sees the
    * old file or the new one, never a part of one. The file's content is
    * flushed before the rename. The folder's entry may not be: a crash can lose
    * the save, which is then made again. Throws when `value` cannot be kept exactly
    * (`NotEncodableError`) or the disk refuses it (its own error, with its code).
    * `readBack`: what a {@link get} answers now.
    */
   async put(
      key: string,
      value: unknown,
   ): Promise<{ rawBytes: number; fileBytes: number; readBack: unknown }> {
      const target = this.fileOf(key);
      const packed = await packSave(key, value);
      const { bytes, rawBytes } = packed;
      await fs.promises.mkdir(this.directory, { recursive: true });
      await whileBusy(() => writeFileDurably(target, bytes));
      return { rawBytes, fileBytes: bytes.length, readBack: packed.value };
   }

   /** What is saved for `key`, with a turn of the event loop after each step. */
   async get(key: string): Promise<SaveRead> {
      const target = this.fileOf(key);
      let bytes: Uint8Array;
      try {
         bytes = await whileBusy(() => fs.promises.readFile(target));
      } catch (error) {
         if (errorCode(error) === "ENOENT") {
            return { found: false, reason: "missing" };
         }
         return { found: false, reason: "unreadable", error: error as Error };
      }
      try {
         return { found: true, ...(await unpackSaveInTurns(key, bytes)) };
      } catch (error) {
         return { found: false, reason: "damaged", error: error as Error };
      }
   }

   /**
    * Whether there is a save of `key` that this release can use, by its first
    * line and its size. Throws when the file cannot be read, which says nothing
    * about the save.
    */
   async has(key: string): Promise<boolean> {
      const target = this.fileOf(key);
      let file: fs.promises.FileHandle;
      try {
         file = await whileBusy(() => fs.promises.open(target, "r"));
      } catch (error) {
         if (errorCode(error) === "ENOENT") return false;
         throw error;
      }
      try {
         const { size } = await file.stat();
         const start = Buffer.alloc(FIRST_LINE_BYTES);
         const { bytesRead } = await file.read(start, 0, start.length, 0);
         return looksWhole(key, start.subarray(0, bytesRead), size);
      } finally {
         await file.close();
      }
   }

   /** The size of every save, by key. No save is read. */
   async list(): Promise<Map<string, number>> {
      const sizes = new Map<string, number>();
      for (const name of await this.names()) {
         if (!KEY.test(name)) continue;
         const stat = await fs.promises
            .stat(path.join(this.directory, name))
            .catch((error) => {
               // Deleted since the folder was read.
               if (errorCode(error) === "ENOENT") return undefined;
               throw error;
            });
         if (stat?.isFile()) sizes.set(name, stat.size);
      }
      return sizes;
   }

   /** Delete the save of `key`, if there is one. */
   async delete(key: string): Promise<void> {
      const target = this.fileOf(key);
      await whileBusy(() => fs.promises.rm(target, { force: true }));
   }

   /** Delete what a killed {@link put} left. Only while none is running. */
   async deleteUnfinished(): Promise<void> {
      for (const name of await this.names()) {
         if (!UNFINISHED.test(name)) continue;
         await fs.promises.rm(path.join(this.directory, name), { force: true });
      }
   }

   private async names(): Promise<string[]> {
      try {
         return await fs.promises.readdir(this.directory);
      } catch (error) {
         if (errorCode(error) === "ENOENT") return [];
         throw error;
      }
   }

   private fileOf(key: string): string {
      // A key names a file, so nothing but a hash may reach the path.
      if (!KEY.test(key)) {
         throw new Error("The key of a save must be a sha256 in hex.");
      }
      return path.join(this.directory, key);
   }
}
