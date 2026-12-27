// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import * as fs from "fs";

type Open = (...args: unknown[]) => Promise<fs.promises.FileHandle>;

/** Every `FileHandle.sync()` goes through `flush`, with the path it was opened at. */
function spyFlushes(
   flush: (target: string, sync: () => Promise<void>) => Promise<void>,
) {
   const open = fs.promises.open as unknown as Open;
   return spyOn(fs.promises, "open").mockImplementation((async (
      target: fs.PathLike,
      ...rest: unknown[]
   ) => {
      const handle = await open(target, ...rest);
      const sync = handle.sync.bind(handle);
      handle.sync = () => flush(String(target), sync);
      return handle;
   }) as typeof fs.promises.open);
}

/** Tell `flushed` each path once it has been flushed. Restore the spy after. */
export function recordFlushes(flushed: (target: string) => void) {
   return spyFlushes(async (target, sync) => {
      await sync();
      flushed(target);
   });
}

/** Fail the flush of each path `fails` picks with `code`. Restore the spy after. */
export function failFlushOf(
   fails: (target: string) => boolean,
   code: string,
   /** Told +1 as a flush starts and -1 as it ends. */
   running: (change: number) => void = () => {},
) {
   return spyFlushes(async (target, sync) => {
      running(1);
      try {
         if (fails(target)) {
            throw Object.assign(new Error(`${code}: fsync`), {
               code,
               syscall: "fsync",
            });
         }
         await sync();
      } finally {
         running(-1);
      }
   });
}
