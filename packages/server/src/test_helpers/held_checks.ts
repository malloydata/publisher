// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { ModelsInMemory } from "../service/compile/saves/models_in_memory";
import { SaveStore } from "../service/compile/saves/save_store";
import { ModelCache } from "../service/model/model_cache";
import type { Environment } from "../service/environment/environment";
import { type HeldChecks, liveChecks } from "../service/start/live_checks";
import type { StoredInputObservation } from "../storage/DatabaseInterface";

/** For a spec that asks nothing of the checks of a version's inputs. */
export const NO_CHECKS: HeldChecks = {
   hold: () => {},
   release: () => {},
   places: () => new Map(),
   recordReadings: async () => {},
};

/** The checks over one environment, with a store that a next start reads. */
export function checksOver(
   environment: Pick<Environment, "catalogId" | "checkedConnections">,
) {
   let rows: readonly StoredInputObservation[] = [];
   const store = {
      listInputObservations: async () => [...rows],
      putInputObservations: async (more: typeof rows) => {
         rows = [...rows, ...more];
      },
   };
   return () => liveChecks(store, () => [environment]);
}

/** The models that a server with its saves in `directory` has in memory. */
export const modelsIn = (directory: string): ModelsInMemory =>
   new ModelsInMemory(
      new SaveStore(directory),
      new ModelCache({ maxBytes: 1 << 30 }),
   );
