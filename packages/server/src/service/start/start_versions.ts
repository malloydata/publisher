// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The work of a start before the server is ready: every version that its rows can
 * make has its compiled models on disk and its record in memory, bound to its stored
 * tables, and what no version lists is deleted. No model is loaded.
 */

import { logger } from "../../logger";
import type { Version } from "../../storage/DatabaseInterface";
import { VERSION_OUTPUT } from "../address/compiler_output";
import { deleteUnlisted } from "../compile/saves/kept_versions";
import type { VersionFile } from "../compile/saves/version_file";
import type { VersionMaker } from "../compile/saves/version_maker";
import type { StartingEnvironment } from "../environment/environment";
import { warmUpTranslator } from "../model/translator_warm_up";
import {
   type BindAtStart,
   loadVersions,
   type VersionState,
} from "./load_versions";
import { type VersionAtStart, versionsAtStart } from "./kept_contracts";
import type { HeldChecks } from "./live_checks";

export type StartedVersion = {
   environmentName: string;
   row: Version;
} & VersionState;

/** `versions`: all but those whose contract lacks an input. `done`: made, or failed for good. */
interface StartProgress {
   versions: number;
   done: number;
}

/** What may still use compiled models on disk, of every environment in the store. */
export interface InStore {
   /** Every version's row: also of an environment that is not registered, and of a watched package. */
   versions: readonly Pick<
      Version,
      "environmentId" | "packageName" | "versionId" | "contentHash"
   >[];
   /** The keys of the saves that a binding's row names. */
   saves: ReadonlySet<string>;
}

export async function startVersions({
   environments,
   published = [],
   inStore,
   directory,
   maker,
   workers,
   bind,
   hold,
   progress,
}: {
   environments: readonly StartingEnvironment[];
   /** The versions that this start published already, from the config: they are not loaded again. */
   published?: readonly StartedVersion[];
   /** Undefined when the store did not say: then nothing is deleted. */
   inStore: InStore | undefined;
   /** The folder of the saves. */
   directory: string;
   maker: Pick<VersionMaker, "make" | "write">;
   workers: number;
   /** Required, so that no start leaves stored tables unbound unseen. */
   bind: BindAtStart;
   hold: HeldChecks["hold"];
   progress(now: StartProgress): void;
}): Promise<{ started: StartedVersion[]; diskFull: boolean }> {
   const isPublished = ({
      environmentId,
      packageName,
      versionId,
   }: Version): boolean =>
      published.some(
         ({ row }) =>
            row.environmentId === environmentId &&
            row.packageName === packageName &&
            row.versionId === versionId,
      );
   const kept: VersionAtStart[] = [];
   const started: StartedVersion[] = [];
   for (const environment of environments) {
      const { environmentName } = environment;
      const found = await versionsAtStart(environment, directory, isPublished);
      kept.push(...found.versions);
      for (const other of found.others) {
         started.push({ environmentName, ...other });
      }
   }

   // The start captures them after these.
   const waiting = started.filter(({ state }) => state === "no_contract");
   const now: StartProgress = {
      versions: kept.length + started.length,
      done: started.length - waiting.length,
   };
   progress({ ...now });
   const mayBeUsed =
      inStore && usableFiles(inStore, [...kept, ...published.map(savedFileOf)]);
   const publishedSaves = published.flatMap((version) =>
      version.state === "loaded" ? version.saves : [],
   );
   const { states, diskFull, saves } = await loadVersions(kept, {
      directory,
      maker,
      workers,
      bind,
      hold,
      listed: mayBeUsed && {
         version: mayBeUsed,
         saves: new Set([...inStore.saves, ...publishedSaves]),
      },
      settled: (_, outcome) => {
         if ("lacks" in outcome) now.versions--;
         else now.done++;
         progress({ ...now });
      },
   });
   for (const [i, { environmentName, row }] of kept.entries()) {
      started.push({ environmentName, row, ...states[i]! });
   }

   // Not while a version lacks its file: what it has on disk would look unlisted.
   const all = [...started, ...published];
   if (mayBeUsed && all.every(({ state }) => state === "loaded")) {
      await deleteUnused(directory, {
         mayBeUsed,
         loaded: all,
         saves: new Set([...inStore!.saves, ...publishedSaves, ...saves]),
      });
   }
   await warmUpTranslator();
   return { started, diskFull };
}

/**
 * Deletes the compiled models that no version uses, only while nothing makes any.
 * `mayBeUsed`: of {@link usableFiles}. `saves`: those that a bind uses. Never rejects.
 */
export async function deleteUnused(
   directory: string,
   {
      mayBeUsed,
      loaded,
      saves,
   }: {
      mayBeUsed: ReturnType<typeof usableFiles>;
      loaded: readonly VersionState[];
      saves: ReadonlySet<string>;
   },
): Promise<void> {
   const keys = new Set(
      loaded.map((s) => "record" in s && s.record.current.compiled?.key),
   );
   await deleteUnlisted(directory, {
      version: (key, file) => keys.has(key) || mayBeUsed(key, file),
      saves,
   }).catch((error: unknown) =>
      logger.error("Could not delete compiled models", { error }),
   );
}

/** For {@link usableFiles}. One captured in part gives no key: its content finds it. */
export const savedFileOf = (
   version: StartedVersion,
): { row: Version; key?: string } => ({
   row: version.row,
   ...(version.state === "loaded" &&
      !version.uncaptured && { key: version.record.current.compiled!.key }),
});

/**
 * Whether a version file may be one of `inStore`: by its key where `kept` gives it,
 * else by its content.
 */
export function usableFiles(
   inStore: InStore,
   kept: readonly Pick<VersionAtStart, "row" | "key">[],
): (key: string, file: VersionFile) => boolean {
   const nameOf = (row: InStore["versions"][number]) =>
      JSON.stringify([row.environmentId, row.packageName, row.versionId]);
   const byName = new Map(kept.map((v) => [nameOf(v.row), v.key]));
   const keys = new Set(byName.values());
   const contents = new Set(
      [...inStore.versions, ...kept.map(({ row }) => row)]
         .filter((row) => byName.get(nameOf(row)) === undefined)
         .map(({ contentHash }) => contentHash),
   );
   return (key, { contentHash, compilerOutput }) =>
      keys.has(key) ||
      (compilerOutput === VERSION_OUTPUT && contents.has(contentHash));
}
