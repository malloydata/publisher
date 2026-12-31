// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Preloaded into a server and its load workers: it stops for good after the step that
 * `HOLD_AT` names, the first time it comes there while `<HOLD_DIR>/armed` exists, and
 * says so with the file `held`. Whoever armed it then kills the process, which lands
 * between two writes without a sleep.
 */

import * as fs from "fs";
import * as path from "path";
import { isMainThread } from "worker_threads";
import { SaveStore } from "../../../../src/service/compile/saves/save_store";

/** In the order in which a publish, a bind and a start come to them. */
export const STEPS = [
   /** The version's folder is in its place. */
   "folder",
   /** A save is written under its temporary name, and not yet renamed. */
   "save-unfinished",
   /** The first save is there, and the others are not. */
   "first-save",
   /** The version's file is there. */
   "version-file",
   /** The folder is marked as one whose row is being written. */
   "marked",
   /** The version's row is committed, or the row of a bind. */
   "row",
   /** The row that keeps what is bound is there. */
   "binding-row",
   /** The first save that nothing lists is deleted. */
   "first-delete",
] as const;
export type Step = (typeof STEPS)[number];

const { HOLD_DIR, HOLD_AT } = process.env;

function reached(step: Step): Promise<never> | undefined {
   if (step !== HOLD_AT || !fs.existsSync(path.join(HOLD_DIR!, "armed")))
      return undefined;
   fs.writeFileSync(path.join(HOLD_DIR!, "held"), step);
   return new Promise<never>(() => {});
}

type Method = (this: unknown, ...of: unknown[]) => Promise<unknown>;

/** Stops after `method` where `stepOf` names the step it did. */
function after<T extends object>(
   prototype: T,
   method: keyof T & string,
   stepOf: (on: never) => Step | undefined,
): void {
   const methods = prototype as unknown as Record<string, Method>;
   const original = methods[method]!;
   methods[method] = async function (...of) {
      const answer = await original.apply(this, of);
      const step = stepOf(this as never);
      if (step) await reached(step);
      return answer;
   };
}

if (HOLD_DIR) {
   after(SaveStore.prototype, "put", ({ directory }: { directory: string }) =>
      path.basename(directory) === "versions" ? "version-file" : "first-save",
   );
   after(SaveStore.prototype, "delete", () => "first-delete");
   const { rename } = fs.promises;
   fs.promises.rename = async (from, to) => {
      if (path.basename(path.dirname(String(to))) === ".compiled")
         await reached("save-unfinished");
      return rename(from, to);
   };
   if (isMainThread) {
      const { VersionStore } = await import(
         "../../../../src/service/versions/version_store"
      );
      const { VersionRepository } = await import(
         "../../../../src/storage/duckdb/VersionRepository"
      );
      const { VersionBindingRepository } = await import(
         "../../../../src/storage/duckdb/VersionBindingRepository"
      );
      const { startWorkersFrom } = await import("./in_workers");
      after(VersionStore.prototype, "place", () => "folder");
      after(VersionStore.prototype, "markCommitting", () => "marked");
      after(VersionRepository.prototype, "commitPublish", () => "row");
      after(VersionRepository.prototype, "bindVersion", () => "row");
      after(
         VersionBindingRepository.prototype,
         "putVersionBinding",
         () => "binding-row",
      );
      startWorkersFrom(new URL("./hold_worker.ts", import.meta.url));
   }
}
