// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The versions of a server: loads them all before it is ready, holds them, and tries
 * again what could not be loaded or bound.
 */

import * as path from "path";
import { PUBLISHER_DATA_DIR } from "../../constants";
import { logger } from "../../logger";
import type {
   InputObservationStore,
   ResourceRepository,
   VersionBindingStore,
} from "../../storage/DatabaseInterface";
import { ModelsInMemory } from "../compile/saves/models_in_memory";
import { SaveStore } from "../compile/saves/save_store";
import { emptySavesIfAsked } from "../compile/saves/version_file";
import { VersionMaker } from "../compile/saves/version_maker";
import { type ModelCache, serverModelCache } from "../model/model_cache";
import { modelsOfRow } from "../extracts/extract_places";
import type { PackageLoadPool } from "../package/load/package_load_pool";
import type { EnvironmentStore } from "../server_root/environment_store";
import { environmentKeyOf } from "../core/registry_keys";
import { bindAtStart } from "./bind_at_start";
import { HeldVersions } from "./held_versions";
import { type HeldChecks, liveChecks } from "./live_checks";
import { startVersions } from "./start_versions";

/** The folder of the saves, in {@link PUBLISHER_DATA_DIR}. No environment has such a name. */
const SAVES = ".compiled";
const BIND_AGAIN_MS = 60_000;
/** The first wait for a manifest that could not be read. */
const READ_MANIFEST_AGAIN_MS = 2_000;

type Store = Pick<
   EnvironmentStore,
   | "finishedInitialization"
   | "getInitError"
   | "serverRootPath"
   | "setStartWork"
   | "setVersionHolder"
> & {
   storageManager: {
      getRepository(): Pick<
         ResourceRepository,
         "listEnvironments" | "listVersionsByEnvironment"
      > &
         Partial<InputObservationStore> &
         Partial<Pick<VersionBindingStore, "listVersionBindings">>;
   };
};

/** Call it before the store starts. */
export function holdVersions(
   store: Store,
   {
      pool,
      workers,
      timeoutMs,
   }: {
      pool: Pick<PackageLoadPool, "makeSaves" | "jobsAfterReady">;
      /** How many jobs compile at once before the server is ready. */
      workers: number;
      /** For how long the start waits for what one version reads. */
      timeoutMs: number;
   },
): {
   held: HeldVersions;
   /** Drops from memory the compiled models that nothing uses ({@link ModelCache.dropIdle}). */
   dropIdleModels(): ReturnType<ModelCache["dropIdle"]>;
   stop(): void;
} {
   const directory = path.join(store.serverRootPath, PUBLISHER_DATA_DIR, SAVES);
   const maker = new VersionMaker(pool);
   type Environments = Parameters<Parameters<Store["setStartWork"]>[0]>[0];
   const cache = serverModelCache();
   let environments: Environments | undefined;
   let checks: HeldChecks;
   const held = new HeldVersions({
      directory,
      maker,
      pool,
      models: new ModelsInMemory(new SaveStore(directory), cache),
      inStore: () => inStore(store.storageManager.getRepository()),
      bind: bindAtStart,
      checks: () => checks,
      environment: (name) =>
         environments?.get(environmentKeyOf(name))?.atStart(),
   });
   let stopped = false;
   let stopBinds = () => {};
   store.setVersionHolder(held);
   store.setStartWork(async (registered) => {
      environments = registered;
      const repository = store.storageManager.getRepository();
      if (!keepsObservations(repository)) {
         throw new Error("The store cannot keep the checks of inputs.");
      }
      ({ held: checks } = await liveChecks(repository, () =>
         registered.values(),
      ));
      await emptySavesIfAsked(directory);
      return (progress) => startNow(registered, repository, progress);
   });
   const startNow = async (
      registered: Environments,
      repository: ReturnType<Store["storageManager"]["getRepository"]>,
      progress: Parameters<typeof startVersions>[0]["progress"],
   ) => {
      let now = { versions: 0, done: 0 };
      const report = (next: typeof now) => progress((now = next));
      const { diskFull } = await held.holdFound(async () =>
         startVersions({
            environments: [...registered.values()].map((each) =>
               each.atStart(),
            ),
            published: held.all(),
            inStore: await inStore(repository),
            directory,
            maker,
            workers,
            bind: bindAtStart,
            hold: checks.hold,
            progress: report,
         }),
      );
      if (!stopped) {
         const ended = () => report({ ...now, done: now.done + 1 });
         await held.captureFound({ workers, timeoutMs, ended });
      }
      await held.serveAll();
      if (diskFull) {
         logger.error(
            "The disk is full, so some versions could not be made ready; free space and restart the server",
         );
      }
      if (stopped) return;
      stopBinds = held.bindEvery(BIND_AGAIN_MS, READ_MANIFEST_AGAIN_MS);
      void store.finishedInitialization.then(() => {
         // It ends too when the start failed; then this server serves nothing.
         if (store.getInitError()) return;
         pool.jobsAfterReady();
         return held.captureWaiting().then(() => held.captureAway(timeoutMs));
      });
   };
   return {
      held,
      dropIdleModels: () => cache.dropIdle(),
      stop: () => {
         stopped = true;
         stopBinds();
         held.stop();
      },
   };
}

const keepsObservations = <R extends Partial<InputObservationStore>>(
   repository: R,
): repository is R & InputObservationStore =>
   repository.listInputObservations !== undefined &&
   repository.putInputObservations !== undefined;

/** Undefined, and logged, when the store cannot say. */
async function inStore(
   repository: ReturnType<Store["storageManager"]["getRepository"]>,
): Promise<Parameters<typeof startVersions>[0]["inStore"]> {
   try {
      const versions = await Promise.all(
         (await repository.listEnvironments()).map(({ id }) =>
            repository.listVersionsByEnvironment(id),
         ),
      );
      const bindings = (await repository.listVersionBindings?.()) ?? [];
      return {
         versions: versions.flat(),
         saves: new Set(bindings.flatMap(modelsOfRow)),
      };
   } catch (error) {
      logger.error(
         "Could not list the versions in the store; no compiled model is deleted",
         { error },
      );
      return undefined;
   }
}
