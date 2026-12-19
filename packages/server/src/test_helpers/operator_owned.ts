// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import fsp from "fs/promises";

interface Owner {
   mode: number;
   uid: number;
}

export interface OperatorOwnedOptions {
   /** The paths that report as an operator's; any other reports as it is. A path opened through a directory descriptor (`/proc/self/fd/N/<name>`) is told by its last segment. */
   scope?: (file: string) => boolean;
   /** Changes what a path reports, after the default: another user's, and writable by its owner alone. */
   adjust?: (file: string, owner: Owner) => Partial<Owner> | undefined;
   /** Runs before a path is opened, to swap it for the race a spec holds the open to. */
   beforeOpen?: (file: string) => void;
}

/**
 * Makes `stat`, `lstat` and an opened handle's `stat` report every path as an
 * operator's (another user's, writable by its owner alone), since a spec
 * cannot chown, and returns what undoes it. `fs.promises` is patched, which
 * the sources checks (service/ingest/work_dir.ts) read through.
 */
export function operatorOwned(options: OperatorOwnedOptions = {}): () => void {
   const view = (file: string, stat: { mode: number; uid: number }) => {
      if (options.scope && !options.scope(file)) return stat;
      const base = { mode: stat.mode & ~0o022, uid: stat.uid + 1 };
      const over = options.adjust?.(file, base) ?? {};
      return Object.defineProperties(Object.create(stat), {
         mode: { value: over.mode ?? base.mode },
         uid: { value: over.uid ?? base.uid },
      });
   };
   const stat = fsp.stat.bind(fsp);
   const lstat = fsp.lstat.bind(fsp);
   const open = fsp.open.bind(fsp);
   const spies = [
      spyOn(fsp, "stat").mockImplementation((async (
         file: string,
         ...rest: []
      ) => view(file, await stat(file, ...rest))) as never),
      spyOn(fsp, "lstat").mockImplementation((async (
         file: string,
         ...rest: []
      ) => view(file, await lstat(file, ...rest))) as never),
      spyOn(fsp, "open").mockImplementation((async (
         file: string,
         ...rest: []
      ) => {
         options.beforeOpen?.(file);
         const handle = await open(file, ...rest);
         const real = handle.stat.bind(handle);
         handle.stat = (async () => view(file, await real())) as never;
         return handle;
      }) as never),
   ];
   return () => {
      for (const spy of spies) spy.mockRestore();
   };
}
